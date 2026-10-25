// Sets RESEND_WEBHOOK_SECRET on this server to the signing secret Resend really uses for our webhook, read from Resend's
// API, so bounce and complaint events are accepted again (2026-10-25: the two did not match since 30 Sep 2026, every
// event was refused as "invalid signature" and Resend disabled the webhook). The secret is never printed; the env file
// is backed up first. Run on each server, then reload the API:
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/fix-resend-webhook-secret.mjs
//   pm2 reload deploy/ecosystem.config.cjs --only churpay-api --update-env
import { readFileSync, writeFileSync, copyFileSync } from "node:fs";

const FILE = process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env";
const WEBHOOK = "https://api.churpay.com/webhooks/resend";
const auth = { Authorization: `Bearer ${process.env.RESEND_API_KEY}` };
const list = await (await fetch("https://api.resend.com/webhooks", { headers: auth })).json();
const hook = (list?.data || []).find((w) => w.endpoint === WEBHOOK);
if (!hook) { console.error(`No Resend webhook for ${WEBHOOK}`); process.exit(2); }
const secret = String((await (await fetch(`https://api.resend.com/webhooks/${hook.id}`, { headers: auth })).json())?.signing_secret || "");
if (!/^whsec_[A-Za-z0-9+/=]{20,}$/.test(secret)) { console.error("Resend did not give a signing secret"); process.exit(2); }
const text = readFileSync(FILE, "utf8");
if (text.includes(`RESEND_WEBHOOK_SECRET=${secret}\n`) || text.endsWith(`RESEND_WEBHOOK_SECRET=${secret}`)) { console.log("Already matches Resend. Nothing changed."); process.exit(0); }
const backup = `${FILE}.bak-${new Date().toISOString().slice(0, 10).replace(/-/g, "")}-resend`;
copyFileSync(FILE, backup);
const next = /^RESEND_WEBHOOK_SECRET=.*$/m.test(text)
  ? text.replace(/^RESEND_WEBHOOK_SECRET=.*$/m, `RESEND_WEBHOOK_SECRET=${secret}`)
  : `${text.replace(/\n?$/, "\n")}RESEND_WEBHOOK_SECRET=${secret}\n`;
writeFileSync(FILE, next, { mode: 0o600 });
console.log(`Updated to Resend's secret (webhook ${hook.status}). Backup: ${backup}`);
