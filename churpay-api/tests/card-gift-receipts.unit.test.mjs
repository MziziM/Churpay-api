// Card gift receipts (founder 2026-11-10: "how about they get whatsapp or email just like we do when they gave on app"):
// a visitor may leave an email for the receipt, and the giver is never told "someone gave for you" about their own gift.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("a visitor's email is checked and kept as the payer's email; a member's comes from their record", async () => {
  const r = await src("src/routes.card-machine.js");
  assert.match(r, /const email = String\(giver\.visitorEmail \|\| ""\)/);
  assert.match(r, /That email address doesn't look right\./);
  assert.match(r, /payerEmail = member\.email \|\| null;/);
  assert.match(r, /\n\s+payerEmail,\n\s+payerType,/);
});

test("the giver isn't told someone gave for them about their own card gift", async () => {
  const a = await src("src/payments/apply-payment-event.js");
  assert.match(a, /const gaveForThemselves =/);
  assert.match(a, /if \(createdTransactionId && intent\.on_behalf_of_member_id && !gaveForThemselves\)/);
});

test("the card machine app asks a visitor for an optional email and sends it", async () => {
  const app = await readFile(new URL("../../card-machine-app/App.js", import.meta.url), "utf8");
  assert.match(app, /Email for the receipt \(optional\)/);
  assert.match(app, /visitorEmail: giver\.visitorEmail/);
});
