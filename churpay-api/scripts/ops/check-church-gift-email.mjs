#!/usr/bin/env node
// Why did the church not get the email for a gift? Read-only: finds the church by part of its name, shows who the
// gift email goes to, whether those addresses have bounced, and its last gifts with what would stop the email for
// each. Changes nothing, sends nothing. Givers' emails and phones are not printed.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/check-church-gift-email.mjs 'saint'"
import { db } from "../../src/db.js";
import { churchGiftEmailRecipients } from "../../src/payment-notification-email.js";

// the email for every gift went live with the deploy of 21 Nov 2026, about 21:20 (South African time)
const LIVE_AT = new Date("2026-11-21T19:20:00Z");
const q = String(process.argv.slice(2).join(" ") || "").trim();
if (q.length < 3) { console.error("Usage: check-church-gift-email.mjs <part of the church's name>"); process.exit(1); }
const when = (d) => (d ? new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" }) : "-");

const flag = String(process.env.PAYMENT_NOTIFICATION_EMAILS_ENABLED || "").trim().toLowerCase();
console.log(`Gift emails on this server: ${["0", "false", "no", "off"].includes(flag) ? "SWITCHED OFF (PAYMENT_NOTIFICATION_EMAILS_ENABLED)" : "on"}`);

const churches = await db.any(`select id, name from churches where name ilike $1 order by name limit 5`, ["%" + q + "%"]);
if (!churches.length) { console.log(`No church has "${q}" in its name.`); process.exit(0); }
for (const c of churches) {
  console.log(`\n== ${c.name}`);
  const to = await churchGiftEmailRecipients(db, c.id);
  console.log(`   The gift email goes to: ${to.join(", ") || "NOBODY (no church login and no admin with an email)"}`);
  for (const email of to) {
    const bounce = await db.oneOrNone(`select event_type, reason, occurred_at from email_bounces where lower(email) = $1 and resolved_at is null order by occurred_at desc limit 1`, [email]).catch(() => null);
    if (bounce) console.log(`   ! ${email} BOUNCED on ${when(bounce.occurred_at)}: ${bounce.event_type}${bounce.reason ? " · " + String(bounce.reason).slice(0, 90) : ""}`);
  }
  const gifts = await db.any(
    `select pi.id, pi.created_at, pi.amount, upper(coalesce(pi.status, 'PENDING')) as status, upper(coalesce(pi.source, '')) as source,
            coalesce(pi.provider, '') as provider, coalesce(pi.payer_type, '') as payer_type,
            (pi.payer_email is not null and pi.payer_email <> '') as has_email,
            t.created_at as received_at, coalesce(t.channel, '') as channel, f.name as fund
       from payment_intents pi
       left join transactions t on t.payment_intent_id = pi.id
       left join funds f on f.id = coalesce(t.fund_id, pi.fund_id)
      where pi.church_id = $1 and pi.created_at > now() - interval '3 days'
      order by pi.created_at desc limit 12`, [c.id]);
  if (!gifts.length) { console.log("   No gift started in the last 3 days."); }
  for (const g of gifts) {
    const reasons = [];
    if (!g.received_at) reasons.push(`not received yet (status ${g.status}): the email goes when the payment is confirmed`);
    else if (new Date(g.received_at) < LIVE_AT) reasons.push("received BEFORE the email for every gift went live (21 Nov, about 21:20)");
    if (/TICKET/.test(g.source)) reasons.push("an event ticket: not covered");
    if (/SUBSCRIPTION/.test(g.source)) reasons.push("a Churpay subscription payment: not a gift");
    console.log(`   ${when(g.created_at)} · R ${Number(g.amount || 0).toFixed(2)} · ${g.fund || "no fund"} · ${g.source || "app"}${g.provider ? " · " + g.provider : ""} · ${g.status}` +
      `${g.received_at ? " · received " + when(g.received_at) : ""}\n      ${reasons.length ? "No email: " + reasons.join("; ") : "An email should have gone to the address above."}`);
  }
  // cash recorded in the app and other gifts that never were a payment
  const other = await db.any(
    `select t.created_at, t.amount, coalesce(t.channel, '') as channel, coalesce(t.provider, '') as provider
       from transactions t where t.church_id = $1 and t.payment_intent_id is null and t.created_at > now() - interval '3 days'
      order by t.created_at desc limit 6`, [c.id]);
  for (const o of other) console.log(`   ${when(o.created_at)} · R ${Number(o.amount || 0).toFixed(2)} · ${o.channel || o.provider || "recorded"} · not a card or online payment\n      No email: only card and online gifts are emailed so far.`);
}
process.exit(0);
