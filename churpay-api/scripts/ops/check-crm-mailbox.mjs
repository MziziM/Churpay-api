// READ-ONLY. Why does Google refuse the CRM mailbox? (founder 2026-11-20: "Google refused the mailbox token: Client is
// unauthorized to retrieve access tokens using this method, or client not authorized for any of the scopes requested",
// with the delegation entry in place and the server's account and key correct.)
// Asks Google for a token four ways and says which ones it grants, so the cause is one of: the key, the delegation's
// scope, or the mailbox user. Reads no mail, changes nothing, and never prints a key or a token.
//   (run as: node --env-file=/etc/churpay/churpay-api.env scripts/ops/check-crm-mailbox.mjs)
import jwt from "jsonwebtoken";

const raw = String(process.env.GMAIL_CRM_SERVICE_ACCOUNT_BASE64 || "").trim();
let sa = null;
try { sa = JSON.parse(raw); } catch { try { sa = JSON.parse(Buffer.from(raw, "base64").toString("utf8")); } catch { sa = null; } }
const box = String(process.env.GMAIL_CRM_MAILBOX || "").trim().toLowerCase();
const user = String(process.env.GMAIL_CRM_USER || box).trim().toLowerCase();
if (!sa || !box) { console.log("GMAIL_CRM_SERVICE_ACCOUNT_BASE64 or GMAIL_CRM_MAILBOX is not set on this server."); process.exit(1); }

async function ask(label, { sub, scope }) {
  const now = Math.floor(Date.now() / 1000);
  const claims = { iss: sa.client_email, scope, aud: "https://oauth2.googleapis.com/token", iat: now, exp: now + 600 };
  if (sub) claims.sub = sub;
  const assertion = jwt.sign(claims, sa.private_key, { algorithm: "RS256" });
  const res = await fetch("https://oauth2.googleapis.com/token", { method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" }, body: new URLSearchParams({ grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer", assertion }) });
  const data = await res.json().catch(() => ({}));
  const ok = res.ok && Boolean(data.access_token);
  console.log(`${ok ? "GRANTED" : "REFUSED"}  ${label}${ok ? "" : `  →  ${data.error || res.status}: ${data.error_description || ""}`}`);
  return ok ? data.access_token : null;
}

console.log(`Account ${sa.client_email} (client ID ${sa.client_id}), acting as ${user}, mailbox ${box}`);
console.log(`Server clock: ${new Date().toISOString()}`);
const plain = await ask("1. the key itself (no mailbox user)", { scope: "https://www.googleapis.com/auth/cloud-platform.read-only" });
const modify = await ask(`2. ${user} with gmail.modify (what the CRM asks for)`, { sub: user, scope: "https://www.googleapis.com/auth/gmail.modify" });
const readonly = await ask(`3. ${user} with gmail.readonly`, { sub: user, scope: "https://www.googleapis.com/auth/gmail.readonly" });
const full = await ask(`4. ${user} with full Gmail (https://mail.google.com/)`, { sub: user, scope: "https://mail.google.com/" });

console.log("");
if (!plain) console.log("The key itself is refused: the key on this server is no longer good. Make a new key for the account and put it on the server.");
else if (modify) {
  const res = await fetch("https://gmail.googleapis.com/gmail/v1/users/me/profile", { headers: { Authorization: `Bearer ${modify}` } });
  const data = await res.json().catch(() => ({}));
  console.log(res.ok ? `Working now: Google opened the mailbox of ${data.emailAddress}. The earlier refusals have passed.` : `Token granted but Gmail said ${res.status}: ${data?.error?.message || ""}`);
} else if (readonly || full) console.log("Google allows this account a different Gmail scope, not gmail.modify. In Google Admin › Domain Wide Delegation, edit the entry's scope to exactly https://www.googleapis.com/auth/gmail.modify");
else console.log(`The key works but Google allows no Gmail scope for ${user}. Either the delegation entry is in a different Google Workspace than ${user.split("@")[1]}, its client ID is not ${sa.client_id}, or it was changed in the last few hours and Google has not applied it yet.`);
