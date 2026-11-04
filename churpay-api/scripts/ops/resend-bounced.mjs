// Sends again the Churpay emails that bounced for one church's email domain, once their mail is fixed
// (2026-11-04: raisetabernacle.org.za's MX pointed at Afrihost's spam filter, like NewLife's in September).
// Reads Resend's own sent list (it also holds the bounces the webhook missed while it was off, 30 Sep–26 Oct) plus our
// email_bounces table. Lists first; nothing is sent without --send. Sign-in codes and password links are never re-sent
// (they have expired); emails that carried a file are listed for sending again from the portal instead.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-bounced.mjs raisetabernacle.org.za
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/resend-bounced.mjs raisetabernacle.org.za --send
//   … --skip="giving is paused"   leaves out emails whose subject holds that text (an old notice that is no longer true)
import { db } from "../../src/db.js";

const domain = String(process.argv[2] || "").trim().toLowerCase().replace(/^@/, "");
const send = process.argv.includes("--send");
const skips = process.argv.filter((a) => a.startsWith("--skip=")).map((a) => a.slice(7).replace(/^"|"$/g, "").toLowerCase()).filter(Boolean);
const days = Number((process.argv.find((a) => a.startsWith("--days=")) || "--days=60").slice(7)) || 60;
if (!/^[a-z0-9.-]+\.[a-z]{2,}$/.test(domain)) { console.error("Give the church's email domain, e.g. raisetabernacle.org.za"); process.exit(2); }
if (!process.env.RESEND_API_KEY) { console.error("RESEND_API_KEY is missing: run with --env-file=/etc/churpay/churpay-api.env"); process.exit(2); }

const auth = { Authorization: `Bearer ${process.env.RESEND_API_KEY}` };
const api = async (path, init = {}) => {
  const r = await fetch(`https://api.resend.com${path}`, { ...init, headers: { ...auth, "Content-Type": "application/json", ...(init.headers || {}) } });
  const body = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(`${init.method || "GET"} ${path}: ${r.status} ${JSON.stringify(body).slice(0, 200)}`);
  return body;
};
const since = Date.now() - days * 86400000;
const ours = (to) => (Array.isArray(to) ? to : [to]).map((t) => String(t || "").toLowerCase()).filter((t) => t.endsWith(`@${domain}`));
const EXPIRED = /\b(code|verify|verification|password|sign[- ]?in|one[- ]time|otp|reset|login)\b/i;

// 1. Everything Resend sent to this domain in the window, newest first.
const sent = [];
for (let after = null, more = true; more;) {
  const page = await api(`/emails?limit=100${after ? `&after=${after}` : ""}`);
  const rows = page.data || [];
  for (const e of rows) if (new Date(e.created_at).getTime() >= since && ours(e.to).length) sent.push(e);
  more = page.has_more && rows.length && new Date(rows.at(-1).created_at).getTime() >= since;
  after = rows.at(-1)?.id;
}
const bouncedIds = new Set((await db.manyOrNone(
  "select provider_email_id from email_bounces where lower(email) like $1 and resolved_at is null and provider_email_id is not null",
  [`%@${domain}`])).map((r) => r.provider_email_id));

// 2. Bounced ones, skipping any the person got later anyway (same subject and address, delivered afterwards).
const delivered = sent.filter((e) => !["bounced", "failed", "suppressed"].includes(e.last_event));
const failed = sent.filter((e) => ["bounced", "failed", "suppressed"].includes(e.last_event) || bouncedIds.has(e.id))
  .filter((e) => !delivered.some((d) => d.subject === e.subject && ours(d.to).join() === ours(e.to).join() && d.created_at > e.created_at))
  .reverse();

if (!failed.length) { console.log(`No bounced Churpay emails to @${domain} in the last ${days} days.`); process.exit(0); }
console.log(`${failed.length} bounced email(s) to @${domain} in the last ${days} days${send ? "" : " (list only: add --send to send them again)"}:\n`);
const resent = [];
for (const e of failed) {
  const line = `${e.created_at.slice(0, 16).replace("T", " ")}  ${ours(e.to).join(", ")}  "${e.subject}"`;
  if (skips.some((k) => String(e.subject || "").toLowerCase().includes(k))) { console.log(`  skip (--skip)  ${line}`); continue; }
  if (EXPIRED.test(e.subject)) { console.log(`  skip (expired code or link)  ${line}`); continue; }
  const full = await api(`/emails/${e.id}`);
  if (Array.isArray(full.attachments) && full.attachments.length) { console.log(`  skip (had a file: send it again from the portal)  ${line}`); continue; }
  if (!send) { console.log(`  will send  ${line}`); continue; }
  const out = await api("/emails", {
    method: "POST",
    headers: { "Idempotency-Key": `resend-bounced-${e.id}` },
    body: JSON.stringify({ from: full.from, to: ours(full.to), subject: full.subject, html: full.html || undefined, text: full.text || undefined, ...(full.reply_to ? { reply_to: full.reply_to } : {}) }),
  });
  resent.push({ id: out.id, line, to: ours(full.to) });
  console.log(`  sent  ${line}`);
}

if (send && resent.length) {
  for (const to of new Set(resent.flatMap((r) => r.to))) {
    await db.none("update email_bounces set resolved_at = now(), resolved_by = $2 where lower(email) = $1 and resolved_at is null", [to, `resent ${new Date().toISOString().slice(0, 10)}`]);
  }
  console.log("\nChecking delivery in 30 seconds…");
  await new Promise((r) => setTimeout(r, 30000));
  for (const r of resent) console.log(`  ${(await api(`/emails/${r.id}`)).last_event || "queued"}  ${r.line}`);
  console.log("\n'delivered' = arrived. 'bounced' or 'suppressed' = still refused: send Claude this output.");
}
process.exit(0);
