import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

// Founder 2026-09-28: "pay with another card is not working". Choosing New card set the choice to "__new", and the
// effect that keeps the choice on a saved card reset it straight back to the default card, so the saved card was
// charged. The effect must leave "__new" alone, and paying must then go to a fresh checkout.
const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
const confirm = app.slice(app.indexOf("function ConfirmScreen("), app.indexOf("function ", app.indexOf("function ConfirmScreen(") + 30));

test("choosing New card sticks, and pays through a fresh checkout", () => {
  // one tap on New card opens Paystack's checkout (founder 2026-09-29: tapping it only ticked a choice)
  assert.match(confirm, /setSelectedSavedMethodId\("__new"\);\s*createIntent\(\{ useSavedCard: false \}\);/);
  assert.match(confirm, /if \(selectedSavedMethodId === "__new" \|\| savedPaymentMethods\.some\(/);
  assert.match(confirm, /const selectedSavedId = usingNewCard \? "" :/);
  assert.match(confirm, /if \(hasSavedCard && selectedSavedId\) return createIntent\(\{ useSavedCard: true/);
});

test("a removed card cannot be charged by falling back to the older one-card field", () => {
  const routes = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  const del = routes.slice(routes.indexOf('router.delete("/payment-methods/:methodId"'), routes.indexOf('router.get("/external-giving/pricing-preview"'));
  assert.match(del, /set revoked_at = now\(\)/);
  assert.match(del, /update members set paystack_authorization_revoked_at = now\(\)/);
  assert.match(routes, /\(String\(member\.paystack_authorization_code \|\| ""\)\.trim\(\) && !member\.paystack_authorization_revoked_at\)/);
});
