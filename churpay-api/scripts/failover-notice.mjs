// Emailed by the standby server the moment it takes over (deploy/standby/churpay-failover.sh).
//   node scripts/failover-notice.mjs <main server> <standby server>
// It runs outside pm2, so it reads the API's env file itself. The same recipients as error alerts.
import fs from "node:fs";

const ENV_FILE = process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env";
try {
  for (const raw of fs.readFileSync(ENV_FILE, "utf8").split(/\r?\n/)) {
    const line = raw.trim();
    const idx = line.indexOf("=");
    if (!line || line.startsWith("#") || idx <= 0) continue;
    const key = line.slice(0, idx).trim();
    let value = line.slice(idx + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) value = value.slice(1, -1);
    if (process.env[key] === undefined) process.env[key] = value;
  }
} catch (err) {
  console.error("[failover-notice] could not read", ENV_FILE, err?.message || err);
}

const [primary = "the main server", standby = "the standby server"] = process.argv.slice(2);
const to = String(process.env.ERROR_ALERT_EMAILS || process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "")
  .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
if (!to.length) {
  console.error("[failover-notice] no recipients configured");
  process.exit(1);
}

const { sendEmail } = await import("../src/email-delivery.js");
const { buildBrandedInfoEmail } = await import("../src/email-branding.js");
const when = new Intl.DateTimeFormat("en-ZA", { dateStyle: "medium", timeStyle: "short", timeZone: "Africa/Johannesburg" }).format(new Date());
const message = buildBrandedInfoEmail({
  subject: "Churpay switched to the standby server",
  recipientName: "Churpay",
  headline: "The standby server took over",
  intro: `${primary} stopped answering for three minutes, so ${standby} stopped it, took over the public address and is now serving giving, the apps and the portals.`,
  statusPill: "TOOK OVER",
  details: [["When", when], ["Now serving", standby], ["Stopped", primary], ["Address", "34.35.48.102 (no DNS change)"]],
  notes: [
    "Nothing needs doing right now: churches can give and sign in as normal.",
    `Before starting ${primary} again, follow deploy/standby/RUNBOOK.md ("After a takeover"), so the two servers never run the background jobs together.`,
  ],
  actionLabel: "Open Google Cloud",
  actionUrl: "https://console.cloud.google.com/compute/instances?project=churpay-30082",
});
let failed = 0;
for (const address of to) {
  try {
    await sendEmail({ to: address, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `failover:${new Date().toISOString().slice(0, 13)}:${address}` });
  } catch (err) {
    failed += 1;
    console.error("[failover-notice] send failed", address, err?.message || err);
  }
}
console.log(`[failover-notice] sent to ${to.length - failed} of ${to.length}`);
process.exit(failed === to.length ? 1 : 0);
