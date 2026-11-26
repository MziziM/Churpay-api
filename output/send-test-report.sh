#!/bin/bash
# Sends ONE test copy of the Monday report, in the new visual layout, to the owner's report addresses.
# Reads production numbers only; writes nothing to the database (the report log is not touched).
# Subject starts with "Test: " so it is easy to tell from the real Monday report.
set -euo pipefail
ssh -o ConnectTimeout=15 churpay-jnb 'cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env --input-type=module' <<'EOF'
const { buildWeeklyReport, renderReportVisual, opsRecipients } = await import("./src/ops-reports.js");
const { sendEmail } = await import("./src/email-delivery.js");
const { buildBrandedInfoEmail } = await import("./src/email-branding.js");

const report = await buildWeeklyReport();
const to = opsRecipients();
const notes = report.lines.length ? report.lines : ["Nothing to report."];
const message = buildBrandedInfoEmail({
  subject: `Test: ${report.subject}`,
  recipientName: "Churpay",
  headline: report.headline,
  intro: report.intro,
  statusPill: report.needsAttention ? "Needs you" : "All good",
  details: [],
  notes: [],
  extraText: [...report.facts.map(([k, v]) => `${k}: ${v}`), ...notes],
  extraHtml: renderReportVisual(report.visual),
  wide: true,
  actionLabel: "Open the owner portal",
  actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/portal`,
});
const stamp = Date.now();
for (const address of to) {
  await sendEmail({ to: address, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `ops-report-test:weekly:${stamp}:${address}` });
}
console.log(`Sent to ${to.length} address(es). Subject: ${message.subject}`);
process.exit(0);
EOF
