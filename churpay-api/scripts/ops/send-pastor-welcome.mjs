#!/usr/bin/env node
// Emails a "choose your password" link to pastors whose profile Churpay made and who have never signed in.
// Without --send it only lists who would be written to. Finds churches by part of the name; "all" means every church.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-pastor-welcome.mjs 'saint'"
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-pastor-welcome.mjs 'saint' --send"
import { db } from "../../src/db.js";
import { pastorNeedsWelcome, pastorSignupEmail, sendPastorWelcome } from "../../src/pastor-welcome-email.js";

const args = process.argv.slice(2);
const send = args.includes("--send");
const q = args.filter((a) => !a.startsWith("--")).join(" ").trim();
if (q.length < 3) { console.error("Usage: send-pastor-welcome.mjs <part of the church's name | all> [--send]"); process.exit(1); }

const rows = await db.any(
  `select m.id, m.full_name, m.email, m.role, m.account_type, m.deleted_at,
          to_jsonb(m)->>'profile_claimed_at' as profile_claimed_at, to_jsonb(m)->>'last_active_at' as last_active_at,
          to_jsonb(m)->>'terms_accepted_at' as terms_accepted_at, to_jsonb(m)->>'password_reset_used_at' as password_reset_used_at,
          m.created_at, c.name as church
     from members m join churches c on c.id = m.church_id
    where lower(coalesce(m.role, '')) = 'pastor' and m.deleted_at is null and ($1 = 'all' or c.name ilike $2)
    order by c.name, m.full_name`, [q.toLowerCase(), "%" + q + "%"]);
if (!rows.length) { console.log("No pastor found."); process.exit(0); }
let sent = 0;
for (const r of rows) {
  // no email on the profile: the one the church gave for the pastor at sign-up is used, if it is free
  let why = "";
  if (!String(r.email || "").trim()) {
    const found = await pastorSignupEmail(db, r.id);
    if (found.email) { r.email = found.email; r.fromSignup = true; } else why = found.why;
  }
  const need = pastorNeedsWelcome(r);
  if (!need.ok && why && need.why === "No email on the profile") need.why += " (" + why + ")";
  if (!need.ok) { console.log(`-  ${r.full_name} · ${r.church} · not written to: ${need.why}`); continue; }
  if (!send) { console.log(`→  ${r.full_name} · ${r.church} · would be emailed at ${r.email}${r.fromSignup ? " (from the sign-up form; saved to the profile when sent)" : ""}`); continue; }
  const out = await sendPastorWelcome(db, r.id).catch((err) => ({ sent: false, why: err?.message || String(err) }));
  console.log(out.sent ? `✓  ${r.full_name} · ${r.church} · emailed at ${out.to}` : `!  ${r.full_name} · ${r.church} · NOT sent: ${out.why}`);
  if (out.sent) sent += 1;
}
console.log(send ? `\n${sent} email(s) sent.` : "\nNothing was sent. Add --send to send.");
process.exit(0);
