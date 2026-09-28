import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { MESSAGE_PACKS, messagePack, SMS_UNITS, unitsFromCounters } from "../src/messaging-pricing.js";

// Founder 2026-09-24: churches buy extra WhatsApp/SMS messages, paid at once (card now, or an EFT invoice), and the
// admins get an email before their messages run out.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const packs = await read("../src/message-packs.js");
const cap = await read("../src/messaging-cap.js");
const router = await read("../src/messaging-router.js");
const gateway = await read("../src/payments/paystack-gateway.js");
const invoices = await read("../src/subscription-invoices.js");
const routes = await read("../src/routes.payments.js");
const app = await read("../public/admin/beta-app.js");
const migration = await read("../migrations/20260924_1400__message_packs.sql");

test("two packs, priced above Twilio's ~R0.46 a message", () => {
  assert.deepEqual(Object.keys(MESSAGE_PACKS), ["MESSAGES_100", "MESSAGES_500"]);
  assert.equal(messagePack("messages_100").priceCents, 6900);
  assert.equal(messagePack("MESSAGES_500").priceCents, 29900);
  for (const p of Object.values(MESSAGE_PACKS)) assert.ok(p.priceCents / p.units > 46, p.code);
  assert.equal(messagePack("nope"), null);
});

test("bought messages are used after the plan's, and a church is capped only when both are gone", () => {
  assert.match(cap, /capped: used >= allowance && credits <= 0/);
  assert.match(cap, /sum\(units\) from church_message_topups where church_id = \$1 and status = 'PAID'/);
  // only the part of a message beyond the plan draws on bought messages, and never more than is left
  assert.match(router, /const take = Math\.min\(unitInc, units - allowance, balance\);/);
  assert.match(router, /credits_used = credits_used \+ \$3/);
});

test("an SMS uses four messages (it costs about four WhatsApps), in the plan and the bought balance alike", () => {
  assert.equal(SMS_UNITS, 4);
  assert.equal(unitsFromCounters({ whatsappUtility: 3, whatsappMarketing: 1, sms: 2 }), 12);
  assert.match(cap, /coalesce\(sms_count, 0\) \* \$\{SMS_UNITS\} as used/);
  assert.match(router, /const unitInc = utilityInc \+ marketingInc \+ smsInc \* SMS_UNITS;/);
});

test("card packs go to Churpay's own Paystack account and are never giving", () => {
  assert.match(packs, /await paystack\("\/transaction\/initialize"/);
  assert.doesNotMatch(packs, /subaccount/);
  assert.match(gateway, /if \(reference\.startsWith\(MESSAGE_PACK_REFERENCE_PREFIX\)\) \{[\s\S]{0,160}return applyPaystackMessagePackEvent\(\{ eventName, data \}\);/);
  assert.ok(gateway.indexOf("MESSAGE_PACK_REFERENCE_PREFIX)) {") < gateway.indexOf('"select * from payment_intents where m_payment_id=$1 or provider_intent_ref=$1 limit 1"'), "packs are handled before any payment-intent lookup");
  assert.match(packs, /throw fail\("The amount paid is less than the pack price\."/);
});

test("EFT packs ride the invoice system without touching the plan", () => {
  assert.match(migration, /on church_subscription_invoices \(church_id, kind\)\s*where status = 'ISSUED'/);
  assert.match(invoices, /if \(claimed\.kind === "MESSAGE_PACK"\) \{[\s\S]{0,200}markTopupPaid\(/);
  assert.match(invoices, /status = 'ISSUED' and coalesce\(kind, 'PLAN'\) = 'PLAN' for update/);
  assert.match(routes, /router\.post\("\/admin\/messaging\/packs", requireAdmin/);
});

test("admins are emailed at 80%, when the plan runs out, when bought messages run low, and when all are gone", () => {
  for (const kind of ["PLAN_NEAR", "PLAN_USED_CREDITS", "CREDITS_LOW", "PAUSED", "PACK_ADDED"]) assert.match(packs, new RegExp(`case "${kind}":`));
  assert.match(packs, /state\.used >= Math\.ceil\(state\.allowance \* 0\.8\) && state\.credits <= 0 && \(await once\(80\)\)/);
  assert.match(packs, /lower\(coalesce\(m\.role, ''\)\) = 'admin'/);
  assert.match(packs, /contact\?\.email \? \{ id: null, email: contact\.email/);
  assert.match(packs, /await sendEmail\(\{ to: person\.email/);
  assert.match(router, /await checkMessagingAlerts\(churchId, row\.periodMonth\)/);
});

test("the portal offers the packs, checks the card payment on return, and always loads the balance", () => {
  assert.match(app, /buyMessages:\{ title:'Buy extra messages'/);
  assert.match(app, /apiRequest\('\/api\/admin\/messaging\/packs\/verify'/);
  assert.match(app, /\\\/notifications\|messaging\\\/packs.*?\.test\(path\)\) return true;/);
});
