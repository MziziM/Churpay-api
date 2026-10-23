// A recurring gift uses the card the member already saved (founder 2026-10-23: 'why recurring do i need to put my card
// again?'): the first gift is charged to it at once, the gift keeps its own copy for the later ones, and the app offers
// the saved cards with New card beside them.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("recurring setup charges the saved card instead of opening a checkout", async () => {
  const src = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  const route = src.slice(src.indexOf('router.post("/recurring-givings"'), src.indexOf('router.get("/recurring-givings"'));
  assert.match(route, /const wantsUseSavedCard = req\.body\?\.useSavedCard === true/);
  assert.match(route, /if \(wantsUseSavedCard && checkoutProvider === "paystack"\) \{[\s\S]*resolveMemberPaystackPaymentMethod\(member\.id, savedPaymentMethodId\)/);
  assert.match(route, /update recurring_givings set paystack_authorization_code=\$2, paystack_authorization_email=\$3/);
  assert.match(route, /gateway\.chargeAuthorization\(\{[\s\S]*source: "RECURRING"/);
  assert.match(route, /await applyPaymentEvent\(checkoutResult\.event\)/);
  assert.match(route, /chargedSavedCard,/);
  const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(app, /useSavedCard: Boolean\(hasSavedCard && !usingNewCard\)/);
  assert.match(app, /else if \(!data\?\.chargedSavedCard\) \{/);
  assert.match(app, /\{savedRows\(\(\) => setRecurringCardsOpen\(false\)\)\}/); // the saved cards offered for a recurring gift
  const api = await readFile(new URL("../../src/api.js", import.meta.url), "utf8");
  assert.match(api, /if \(useSavedCard\) body\.useSavedCard = true;/);
});
