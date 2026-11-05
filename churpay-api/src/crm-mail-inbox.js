// Replies from churches land on the CRM timeline (founder 2026-10-09: "lets do it now"). An email a rep sends from the
// CRM carries the reply-to crm+<leadId>@churpay.com; the church's answer lands in the crm@churpay.com mailbox on
// Google Workspace. Every five minutes this reads that mailbox through the Gmail API (a service account the Workspace
// admin allowed to act as the mailbox: domain-wide delegation, scope gmail.modify), files each new message under the
// right church (by the plus-address, else by the sender's email against the church's contacts), tells the rep in the
// CRM and sends them a copy by email, then labels the message "Churpay filed" so it is never filed twice.
import jwt from "jsonwebtoken";
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const SCOPE = "https://www.googleapis.com/auth/gmail.modify";
const LABEL = "Churpay filed";
let cachedToken = null;

function serviceAccount() {
  const raw = String(process.env.GMAIL_CRM_SERVICE_ACCOUNT_BASE64 || "").trim();
  if (!raw) return null;
  try { return JSON.parse(raw); } catch { try { return JSON.parse(Buffer.from(raw, "base64").toString("utf8")); } catch { return null; } }
}
export function mailbox() { return String(process.env.GMAIL_CRM_MAILBOX || "").trim().toLowerCase(); }
// the Workspace user whose mailbox holds the crm@ address (founder's choice 2026-10-09: an alias on his own mailbox,
// no extra seat); only mail addressed to the alias is ever read or labelled
export function mailboxUser() { return String(process.env.GMAIL_CRM_USER || mailbox()).trim().toLowerCase(); }
export function addressedToAlias(addresses, box = mailbox()) {
  const [user, domain] = String(box || "").split("@"); if (!user) return false;
  const re = new RegExp(`(^|[<,\\s])${user.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(\\+[^@\\s>]*)?@${domain.replace(/\./g, "\\.")}`, "i");
  return addresses.some((a) => re.test(String(a || "")));
}
export function replyAddressFor(leadId) {
  const box = mailbox(); if (!box || !leadId) return null;
  const [user, domain] = box.split("@"); return `${user}+${leadId}@${domain}`;
}
// the church's own lead id, from the plus-address the reply was sent to
export function leadIdFromAddresses(addresses, box = mailbox()) {
  const [user, domain] = String(box || "").split("@"); if (!user) return null;
  const re = new RegExp(`${user.replace(/[.*+?^${}()|[\\]\\\\]/g, "\\\\$&")}\\+([0-9a-f-]{36})@${domain.replace(/\\./g, "\\\\.")}`, "i");
  for (const a of addresses) { const m = re.exec(String(a || "")); if (m) return m[1].toLowerCase(); }
  return null;
}
export function fromEmail(header) { const m = /<([^>]+)>/.exec(String(header || "")); return (m ? m[1] : String(header || "")).trim().toLowerCase(); }
// the reply without the quoted message under it
export function stripQuoted(text) {
  const lines = String(text || "").replace(/\r/g, "").split("\n"); const out = [];
  for (const l of lines) { if (/^On .+ wrote:$/.test(l.trim()) || /^-{2,}\s*Original Message/i.test(l) || /^From: .+/.test(l) && out.length) break; if (l.startsWith(">")) continue; out.push(l); }
  return out.join("\n").trim();
}
function decodeBody(part) {
  if (!part) return "";
  if (part.mimeType === "text/plain" && part.body?.data) return Buffer.from(part.body.data, "base64url").toString("utf8");
  for (const p of part.parts || []) { const t = decodeBody(p); if (t) return t; }
  if (part.mimeType === "text/html" && part.body?.data) return Buffer.from(part.body.data, "base64url").toString("utf8").replace(/<style[\s\S]*?<\/style>/gi, "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim();
  return "";
}

async function accessToken() {
  if (cachedToken && cachedToken.exp > Date.now() + 60000) return cachedToken.token;
  const sa = serviceAccount(); const box = mailbox();
  if (!sa || !box) throw new Error("GMAIL_CRM_SERVICE_ACCOUNT_BASE64 or GMAIL_CRM_MAILBOX is not set");
  const now = Math.floor(Date.now() / 1000);
  const assertion = jwt.sign({ iss: sa.client_email, sub: mailboxUser(), scope: SCOPE, aud: "https://oauth2.googleapis.com/token", iat: now, exp: now + 3600 }, sa.private_key, { algorithm: "RS256" });
  const res = await fetch("https://oauth2.googleapis.com/token", { method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" }, body: new URLSearchParams({ grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer", assertion }) });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || !data.access_token) throw new Error(`Google refused the mailbox token: ${data.error_description || data.error || res.status}`);
  cachedToken = { token: data.access_token, exp: Date.now() + Number(data.expires_in || 3600) * 1000 };
  return cachedToken.token;
}
async function gmail(path, { method = "GET", body } = {}) {
  const token = await accessToken();
  const res = await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/${path}`, { method, headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" }, body: body ? JSON.stringify(body) : undefined });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(`Gmail ${path}: ${data.error?.message || res.status}`), { transient: res.status === 429 || res.status >= 500 });
  return data;
}
// Google answers a busy moment with a 429 or 5xx, or the connection drops; the next run (5 minutes later) reads the same
// unfiled mail again, so one miss loses nothing. Only three in a row (15 minutes) is an error worth an alert (2026-11-05:
// a single "Gmail messages?q=…" failure emailed the owner).
let transientFailures = 0;
const isTransient = (err) => err?.transient === true || err?.name === "TypeError" || /fetch failed|ECONNRESET|ETIMEDOUT|socket hang up/i.test(String(err?.message || ""));
async function filedLabelId() {
  const list = await gmail("labels");
  const found = (list.labels || []).find((l) => l.name === LABEL);
  if (found) return found.id;
  return (await gmail("labels", { method: "POST", body: { name: LABEL, labelListVisibility: "labelShow", messageListVisibility: "show" } })).id;
}

export async function runCrmMailInbox({ limit = 25 } = {}) {
  const result = { seen: 0, filed: 0, unmatched: 0, failed: 0, error: null };
  if (!serviceAccount() || !mailbox()) return { ...result, skipped: true, reason: "not configured" };
  try {
    const labelId = await filedLabelId();
    const [aliasUser] = mailbox().split("@");
    const list = await gmail(`messages?q=${encodeURIComponent(`-label:"${LABEL}" newer_than:7d -from:me to:${aliasUser}`)}&maxResults=${limit}`);
    for (const m of list.messages || []) {
      result.seen += 1;
      try {
        const msg = await gmail(`messages/${m.id}?format=full`);
        const h = Object.fromEntries((msg.payload?.headers || []).map((x) => [x.name.toLowerCase(), x.value]));
        const sender = fromEmail(h.from);
        const addresses = [h.to, h.cc, h["delivered-to"], h["x-original-to"], h["x-forwarded-to"]];
        if (!addressedToAlias(addresses)) continue; // someone else's mail in a shared mailbox: never read further, never labelled
        let leadId = leadIdFromAddresses(addresses);
        if (leadId && !(await db.oneOrNone(`select 1 from sales_leads where id = $1`, [leadId]))) leadId = null;
        if (!leadId && sender) {
          const row = await db.oneOrNone(
            `select l.id from sales_leads l where lower(l.email) = $1 and l.stage <> 'LOST'
             union all select c.lead_id from sales_lead_contacts c where lower(c.email) = $1 order by 1 limit 1`, [sender]);
          leadId = row?.id || null;
        }
        if (!leadId) { result.unmatched += 1; await gmail(`messages/${m.id}/modify`, { method: "POST", body: { addLabelIds: [labelId] } }); continue; }
        const lead = await db.one(`select id, church_name as "churchName", lower(owner_email) as "ownerEmail" from sales_leads where id = $1`, [leadId]);
        const text = stripQuoted(decodeBody(msg.payload)).slice(0, 4000) || "(no text)";
        const subject = String(h.subject || "(no subject)").slice(0, 160);
        await db.tx(async (t) => {
          await t.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'EMAIL', $2, $3)`, [lead.id, `Reply from ${sender}: ${subject}\n\n${text}`, "system"]);
          await t.none(`update sales_leads set last_activity_at = now(), updated_at = now() where id = $1`, [lead.id]);
          if (lead.ownerEmail) await t.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body) values ($1, 'REPLY', $2, $3, $4)`,
            [lead.ownerEmail, lead.id, `${lead.churchName} replied`, text.slice(0, 480)]);
        });
        if (lead.ownerEmail) {
          const mail = buildBrandedInfoEmail({ subject: `${lead.churchName} replied: ${subject}`, recipientName: "there", headline: `${lead.churchName} replied`,
            intro: `From ${sender}. It is on the church's timeline in the CRM; answer from there so the thread stays in one place.`,
            extraText: [text], extraHtml: `<pre style="white-space:pre-wrap;font:inherit;margin:0">${text.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c])}</pre>`, statusPill: "REPLY" });
          await sendEmail({ to: lead.ownerEmail, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `crm-reply:${m.id}` }).catch(() => {});
        }
        await gmail(`messages/${m.id}/modify`, { method: "POST", body: { addLabelIds: [labelId] } });
        result.filed += 1;
      } catch (err) { result.failed += 1; console.error("[crm-mail] message", m.id, err?.message || err); }
    }
    transientFailures = 0;
  } catch (err) {
    result.error = err?.message || String(err);
    if (isTransient(err) && ++transientFailures < 3) console.warn("[crm-mail] Google busy, trying again next run:", result.error);
    else { console.error("[crm-mail]", result.error); transientFailures = 0; }
  }
  return result;
}
