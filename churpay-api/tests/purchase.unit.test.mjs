// Purchase, step 1 (founder 2026-10-27: e-procurement named "Purchase"; quotes from R2 000; Church+ and a R199 Growth
// add-on; ministry leaders ask). Rules, the router's guards and the portal wiring.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { approvalSteps, quotesNeeded, nextStep, rolesForStep, splitWarning, purchaseSettings, formatRef, PURCHASE_ADDON } from "../src/purchase-rules.js";

test("who says yes and how many quotes, by amount", () => {
  assert.deepEqual(approvalSteps(1500), ["TREASURER"]);
  assert.deepEqual(approvalSteps(9999), ["TREASURER"]);
  assert.deepEqual(approvalSteps(18500), ["TREASURER", "PASTOR"]);
  assert.deepEqual(approvalSteps(26000), ["TREASURER", "PASTOR", "COUNCIL"]);
  assert.equal(quotesNeeded(1999.99), 1);
  assert.equal(quotesNeeded(2000), 3);
  assert.equal(nextStep(18500, ["TREASURER"]), "PASTOR");
  assert.equal(nextStep(18500, ["TREASURER", "PASTOR"]), null);
  const own = purchaseSettings({ quote_from: 5000, pastor_from: 15000, council_from: 50000 });
  assert.equal(quotesNeeded(4000, own), 1);
  assert.deepEqual(approvalSteps(18500, own), ["TREASURER", "PASTOR"]);
});

test("the pastor step falls to an admin only when the church has no pastor login", () => {
  assert.deepEqual(rolesForStep("PASTOR"), ["pastor"]);
  assert.deepEqual(rolesForStep("PASTOR", { churchHasPastor: false }), ["pastor", "admin"]);
  assert.ok(rolesForStep("TREASURER").includes("finance"));
});

test("an order split to stay under a limit is flagged", () => {
  assert.equal(splitWarning(9000, []), "");
  assert.match(splitWarning(9000, [{ amount: 6000 }]), /1 other ask to this supplier in the last 30 days brings the total to R15 000, which needs the treasurer and the pastor to approve\./);
  assert.match(splitWarning(1500, [{ amount: 1000 }]), /three quotes/);
  assert.equal(splitWarning(500, [{ amount: 400 }]), "");
});

test("numbers and the add-on price", () => {
  assert.equal(formatRef("PO", 2026, 14), "PO-2026-0014");
  assert.equal(PURCHASE_ADDON.monthlyCents, 19900);
  assert.equal(PURCHASE_ADDON.annualCents, 199000);
});

test("the router guards: plan, second person, declaration, reasons", async () => {
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /if \(tier === "CHURCH_PLUS" \|\| tier === "ENTERPRISE"\) return \{ state: "INCLUDED", tier \};/);
  assert.match(src, /if \(addon\?\.status === "ACTIVE"\) return \{ state: "ADDON", tier, billing: addon\.billing \};/);
  assert.match(src, /Someone else must confirm a bank account you typed in\./);
  assert.match(src, /You asked for this, so someone else must approve it\./);
  assert.match(src, /Confirm you are not related to the supplier and gain nothing from this\./);
  assert.match(src, /Say why you chose a quote that is not the cheapest\./);
  assert.match(src, /needs \$\{needed\} quotes/);
  const payments = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(payments, /router\.use\(createPurchaseRouter\(\{ db, requireStaff \}\)\);/);
});

test("the portal shows Money › Purchase to askers and approvers, and the owner can switch the add-on on", async () => {
  const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
  assert.match(app, /purchase:\{ title:'Purchase'/);
  assert.match(app, /if\(panelName === 'giving' && sectionKey === 'purchase'\) return betaPurchaseVisible\(\);/);
  const html = await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8");
  assert.match(html, /data-section="purchase"/);
  assert.match(html, /\/admin\/beta-purchase\.js/);
  const sunset = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
  assert.match(sunset, /\['purchase', 'Purchase', \[\]\]/);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /Add Purchase · R199 a month/);
  assert.doesNotMatch(page, /backdrop[^\n]*addEventListener\('click', *closeModal\)/, "forms never close on a tap outside");
  const owner = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(owner, /id="suDetailPurchaseAddon"/);
  const superRoutes = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(superRoutes, /router\.post\("\/churches\/:churchId\/addons\/purchase", requireSuperOwner/);
});
