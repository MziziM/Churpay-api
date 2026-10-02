#!/usr/bin/env node
// Sends the morning "churches waiting for FICA review" email once, now, to one address, built by the same code as
// the job (buildOnboardingReviewNudgeEmail). It lists the churches waiting today (any age); if none are waiting it
// uses two sample rows, marked as samples. Nothing else is sent and nothing is written.
//
//   node scripts/send-fica-review-test.mjs --to you@churpay.com
import "dotenv/config";
import { db } from "../src/db.js";
import { sendEmail } from "../src/email-delivery.js";
import { buildOnboardingReviewNudgeEmail } from "../src/notification-jobs.js";

const i = process.argv.indexOf("--to");
const to = i >= 0 ? String(process.argv[i + 1] || "").trim() : "";
if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(to)) {
  console.error("Give the address: --to you@churpay.com");
  process.exit(1);
}

try {
  let rows = await db.manyOrNone(
    `select church_name as "churchName", admin_full_name as "adminName", admin_email as "adminEmail",
            verification_status as "status", round(extract(epoch from (now() - created_at)) / 3600)::int as "hoursWaiting"
       from church_onboarding_requests
      where lower(coalesce(verification_status, 'pending')) in ('pending', 'proof_uploaded', 'payment_review')
        and approved_church_id is null
      order by created_at asc
      limit 50`
  );
  const sample = !rows.length;
  if (sample) {
    rows = [
      { churchName: "Sample: Grace Family Church", adminName: "Thandi Mokoena", adminEmail: "thandi@example.com", hoursWaiting: 31, status: "pending" },
      { churchName: "Sample: Victory Chapel", adminName: "Sipho Ndlovu", adminEmail: "sipho@example.com", hoursWaiting: 76, status: "proof_uploaded" },
    ];
  }
  const mail = buildOnboardingReviewNudgeEmail(rows);
  await sendEmail({ to, subject: `[Test] ${mail.subject}`, html: mail.html, text: mail.text });
  console.log(`Sent to ${to}: ${rows.length} ${sample ? "sample " : ""}church${rows.length === 1 ? "" : "es"}.`);
} finally {
  await db.close?.();
}
