// Founder 2026-12-01: "uploaded statement doesnt connect waapoint payments automatically they want us to do it
// manually". A Paystack payout on a bank statement was recognised (by the bank's wording) and left out of money in,
// because its gifts are already in giving. A WAPPoint card machine payout was not, so the church sorted it by hand.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("a WAPPoint payout on a bank statement is recognised by its exact amount and date, and left out of money in", async () => {
  const app = await src("public/admin/beta-app.js");
  const at = app.indexOf("function betaStatementCardPayout(row){");
  const fn = app.slice(at, app.indexOf("function betaStatementIncomeCategory(row){", at));
  assert.match(fn, /p\.provider === 'WAPPoint' && Math\.abs\(Number\(p\.netToChurchAmount \|\| 0\) - income\) < 0\.005/);
  assert.match(fn, /\(days >= -1 && days <= 7\) \|\| named/, "the same amount months later is not a payout unless the bank names WAPPoint");
  // checked before the Paystack wording, and carried through the inbox to the server under its own name
  assert.ok(app.indexOf("betaStatementCardPayout(row)) return Object.assign(base, { importType:'CARD_SETTLEMENT'") < app.indexOf("betaStatementIsPaystackSettlement(row)) return Object.assign(base"));
  assert.match(app, /line\.skipReason = 'CARD_SETTLEMENT'; line\.why = 'WAPPoint payout · already in your giving';/);
  assert.match(app, /importType:line\.skipReason \|\| 'PAYSTACK_SETTLEMENT', reviewStatus:'SKIPPED', skipImport:true, skipReason:line\.skipReason \|\| 'PAYSTACK_SETTLEMENT'/);
  const api = await src("src/routes.payments.js");
  assert.equal((api.match(/skipReason === "CARD_SETTLEMENT" \|\|/g) || []).length, 2);
  assert.match(api, /\["PAYSTACK_SETTLEMENT", "CARD_SETTLEMENT", "ALREADY_POSTED", "DUPLICATE"\]\.includes/, "the inbox line is done once sent");
  assert.equal((api.match(/\('PAYSTACK_SETTLEMENT','CARD_SETTLEMENT','ALREADY_POSTED','DUPLICATE'\)/g) || []).length, 4);
});
