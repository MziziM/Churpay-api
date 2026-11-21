#!/usr/bin/env node
// Sends the church its email for card and online gifts that came in just BEFORE the email for every gift went live
// (21 Nov 2026, about 21:20), so they were never emailed. Without --send it only lists them. Gifts after that time
// were emailed when they came in and are never sent again by this.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-church-gift-email.mjs 'saint'"
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-church-gift-email.mjs 'saint' --send"
import { db } from "../../src/db.js";
import { buildChurchGiftNotifications } from "../../src/payment-notification-email.js";
import { sendEmail } from "../../src/email-delivery.js";

const LIVE_AT = new Date("2026-11-21T19:20:00Z");
const args = process.argv.slice(2);
const send = args.includes("--send");
const days = Number((args.find((a) => a.startsWith("--days=")) || "").slice(7)) || 2;
const q = args.filter((a) => !a.startsWith("--")).join(" ").trim();
if (q.length < 3) { console.error("Usage: send-church-gift-email.mjs <part of the church's name> [--days=2] [--send]"); process.exit(1); }
const when = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });

const gifts = await db.any(
  `select t.id, t.created_at, t.amount, t.payer_name, lower(coalesce(t.payer_type, '')) as payer_type, t.payer_email,
          coalesce(t.reference, pi.m_payment_id) as reference, coalesce(t.provider, pi.provider, '') as provider,
          upper(coalesce(pi.source, '')) as source, lower(coalesce(pi.metadata->>'anonymous', '')) as meta_anonymous,
          f.name as fund, c.id as church_id, c.name as church
     from transactions t
     join payment_intents pi on pi.id = t.payment_intent_id
     join churches c on c.id = t.church_id
     left join funds f on f.id = t.fund_id
    where c.name ilike $1 and t.created_at < $2 and t.created_at > $2::timestamptz - ($3 || ' days')::interval
      and upper(coalesce(pi.source, '')) not like '%TICKET%' and upper(coalesce(pi.source, '')) not like '%SUBSCRIPTION%'
    order by t.created_at`, ["%" + q + "%", LIVE_AT, String(days)]);
if (!gifts.length) { console.log(`No gift at a church with "${q}" in its name in the ${days} days before the email went live.`); process.exit(0); }
let sent = 0;
for (const g of gifts) {
  const anonymous = g.payer_type === "anonymous" || ["1", "true", "yes", "on"].includes(g.meta_anonymous);
  const mails = await buildChurchGiftNotifications(db, {
    churchId: g.church_id, giverEmail: g.payer_email || "", churchName: g.church, amount: Number(g.amount || 0), fundName: g.fund || "",
    payerName: g.payer_name || "", anonymous, provider: g.provider ? g.provider.charAt(0).toUpperCase() + g.provider.slice(1) : "", reference: g.reference || "", createdAt: g.created_at,
  });
  const line = `${when(g.created_at)} · R ${Number(g.amount || 0).toFixed(2)} · ${g.fund || "no fund"} · ${g.church} · from ${anonymous ? "Anonymous" : g.payer_name || "Someone"}`;
  if (!mails.length) { console.log(`-  ${line} · nobody to email at this church`); continue; }
  if (!send) { console.log(`→  ${line} · would be emailed to ${mails.map((m) => m.to).join(", ")}`); continue; }
  for (const m of mails) {
    try { await sendEmail({ to: m.to, subject: m.subject, html: m.html || "", text: m.text || "" }); sent += 1; console.log(`✓  ${line} · emailed to ${m.to}`); }
    catch (err) { console.log(`!  ${line} · NOT sent to ${m.to}: ${err?.message || err}`); }
  }
}
console.log(send ? `\n${sent} email(s) sent.` : "\nNothing was sent. Add --send to send.");
process.exit(0);
