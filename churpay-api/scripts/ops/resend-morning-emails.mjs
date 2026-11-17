// Sends this morning's emails again, in the wide layout (founder 2026-11-17: "make all the emails wide and resend them
// for this morning"): the owner's morning health report and today's sales digest. Email only: no WhatsApp or SMS, and
// the logs that stop a second send are not touched, so tomorrow's emails go out as normal. The figures are worked out
// again now, so they may differ slightly from the 07:00 ones.
// Lists first; nothing is sent without --send. Without --everyone only the owner's own emails go; with it, each sales
// rep who got a digest this morning gets theirs again too.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-morning-emails.mjs                     (shows only)
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-morning-emails.mjs --send              (owner only)
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-morning-emails.mjs --send --everyone   (reps too)
import { db } from "../../src/db.js";
import { buildDailyHealth, renderReportVisual, opsRecipients } from "../../src/ops-reports.js";
import { buildSalesDigest } from "../../src/sales-digest-jobs.js";
import { buildBrandedInfoEmail } from "../../src/email-branding.js";
import { sendEmail } from "../../src/email-delivery.js";

const send = process.argv.includes("--send"), everyone = process.argv.includes("--everyone");
const stamp = Date.now();
const out = [];

// 1. the owner's morning health report
const report = await buildDailyHealth(new Date());
const notes = report.lines.length ? report.lines : ["Nothing to report."];
const health = buildBrandedInfoEmail({
  subject: report.subject, recipientName: "Churpay", headline: report.headline, intro: report.intro,
  statusPill: report.needsAttention ? "Needs you" : "All good", details: [], notes: [],
  extraText: [...report.facts.map(([k, v]) => `${k}: ${v}`), ...notes], extraHtml: renderReportVisual(report.visual), wide: true,
  actionLabel: "Open the owner portal", actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/portal`,
});
for (const to of opsRecipients()) out.push({ to, what: "Morning health", mail: { subject: health.subject, text: health.text, html: health.html }, key: `resend-morning:health:${stamp}:${to}` });

// 2. today's sales digest, for those who got one this morning
const got = await db.any(
  `select lower(r.email) as email, r.full_name as "fullName",
          exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES') as "canSignIn"
     from sales_reps r join sales_digest_log g on lower(g.recipient_email) = lower(r.email) and g.digest_date = (now() at time zone 'Africa/Johannesburg')::date
    where r.active and r.digest_enabled`).catch((err) => { console.log("Sales digest skipped:", err.message); return []; });
for (const r of got) {
  if (r.canSignIn && !everyone) { console.log(`left out (a rep; add --everyone): ${r.email}`); continue; }
  const digest = await buildSalesDigest(r);
  if (!digest) { console.log(`nothing in the digest now: ${r.email}`); continue; }
  out.push({ to: r.email, what: "Sales digest", mail: digest.mail, key: `resend-morning:digest:${stamp}:${r.email}` });
}

for (const m of out) {
  console.log(`${send ? "sending" : "would send"}: ${m.what} → ${m.to} · ${m.mail.subject}`);
  if (send) await sendEmail({ to: m.to, ...m.mail, idempotencyKey: m.key });
}
console.log(send ? `${out.length} email${out.length === 1 ? "" : "s"} sent.` : `${out.length} email${out.length === 1 ? "" : "s"} would be sent. Add --send to send.`);
process.exit(0);
