// Sends the owner a sample of the rep's sign-up email (founder 2026-11-20: "send me email", after "i want to make it
// special for sales rep everytime we get a sign up" and "copy me always"). Two emails go to each portal owner and to
// nobody else: the one a rep gets, and the owner's own copy. They use the newest real sign-up a rep owns (else the
// newest sign-up and an active rep), so the names are real. Nothing is marked as sent: the real emails are untouched.
// Lists first; nothing is sent without --send.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-signup-email-sample.mjs           (shows only)
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/send-signup-email-sample.mjs --send
import { db } from "../../src/db.js";
import { repSignupEmailParts } from "../../src/sales-signup-email.js";
import { buildBrandedInfoEmail } from "../../src/email-branding.js";
import { sendEmail } from "../../src/email-delivery.js";

const send = process.argv.includes("--send");
try {
  const owners = await db.any(
    `select lower(c.email) as email, coalesce((select r.full_name from sales_reps r where lower(r.email) = lower(c.email) limit 1), '') as name
       from super_admin_credentials c where upper(coalesce(c.super_role, '')) = 'OWNER'`);
  const row = await db.oneOrNone(
    `select o.church_name as "churchName", o.church_city as town, o.subscription_plan_code as "planCode", o.admin_full_name as "contactName",
            o.created_at as "signedUpAt", lower(r.email) as "repEmail", r.full_name as "repFullName"
       from church_onboarding_requests o
       left join sales_leads l on l.onboarding_request_id = o.id and l.owner_email is not null
       left join sales_reps r on lower(r.email) = lower(l.owner_email) and r.active
      where lower(coalesce(o.verification_status, '')) not in ('rejected', 'declined') and lower(coalesce(o.admin_email, '')) not like '%@example.com'
      order by (r.email is not null) desc, o.created_at desc limit 1`);
  if (!row || !owners.length) { console.log(!row ? "No sign-up to make a sample from." : "No portal owner to send to."); process.exit(0); }
  if (!row.repFullName) {
    const rep = await db.oneOrNone(`select lower(email) as email, full_name from sales_reps where active order by created_at asc limit 1`);
    row.repEmail = rep?.email || ""; row.repFullName = rep?.full_name || "Your rep";
  }
  const month = await db.one(
    `select count(*)::int as n, trim(to_char(($2::timestamptz at time zone 'Africa/Johannesburg'), 'Month')) as name
       from sales_leads l join church_onboarding_requests o on o.id = l.onboarding_request_id
      where lower(l.owner_email) = $1
        and date_trunc('month', o.created_at at time zone 'Africa/Johannesburg') = date_trunc('month', $2::timestamptz at time zone 'Africa/Johannesburg')
        and o.created_at <= $2::timestamptz`, [row.repEmail, row.signedUpAt]);
  const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  const common = { ...row, monthCount: Math.max(1, month.n), monthName: month.name, crmUrl: `${base}/super/sales` };
  console.log(`Sample from: ${row.churchName} · rep ${row.repFullName} · ${common.monthCount} this ${month.name}`);
  const stamp = Date.now();
  for (const owner of owners) {
    const mails = [
      ["the rep's email", buildBrandedInfoEmail(repSignupEmailParts(common))],
      ["your copy", buildBrandedInfoEmail(repSignupEmailParts({ ...common, copyFor: owner.name }))],
    ];
    for (const [what, mail] of mails) {
      if (!send) { console.log(`would send to ${owner.email}: ${what} · "${mail.subject}"`); continue; }
      await sendEmail({ to: owner.email, subject: `Sample (${what}): ${mail.subject}`, html: mail.html, text: mail.text, idempotencyKey: `signup-sample:${stamp}:${owner.email}:${what}` });
      console.log(`sent to ${owner.email}: ${what}`);
    }
  }
  if (!send) console.log("Nothing sent. Add --send to send them.");
} finally {
  await db.close?.();
}
process.exit(0);
