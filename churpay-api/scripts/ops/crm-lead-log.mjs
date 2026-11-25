#!/usr/bin/env node
// READ-ONLY. What is logged against a church in the CRM? (Founder 2026-11-25: "conversion not showing on mmuso",
// after logging a WhatsApp chat.) For each CRM church matching the name: its last entries, newest first, with who
// logged it, when, and for a WhatsApp how many messages of the chat were saved from each side. It changes nothing.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/crm-lead-log.mjs --church='Mmuso'"
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const church = arg("church");
if (!church) { console.error("Name the church: --church='part of the name'"); process.exit(2); }
const leads = await db.any(
  `select l.id, l.church_name, l.stage, l.owner_email, l.updated_at,
          (select count(*)::int from sales_activities a where a.lead_id = l.id) as entries
     from sales_leads l where l.church_name ilike '%' || $1 || '%' order by l.updated_at desc limit 8`, [church]);
if (!leads.length) { console.log("No CRM church matches that name."); process.exit(0); }
const when = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg" });
if (leads.length > 1) console.log(`${leads.length} CRM churches match "${church}". A chat logged on one does not show on another:\n`);
for (const l of leads) {
  console.log(`${l.church_name} · ${l.stage} · rep ${l.owner_email || "none"} · ${l.entries} entries · id ${String(l.id).slice(0, 8)}`);
  const acts = await db.any(
    `select kind, outcome, actor_email, created_at, edited_at, left(coalesce(note, ''), 60) as note, chat
       from sales_activities where lead_id = $1 order by created_at desc limit 8`, [l.id]);
  if (!acts.length) console.log("   nothing logged.");
  for (const a of acts) {
    const chat = Array.isArray(a.chat) ? a.chat : [];
    const mine = chat.filter((m) => m.from === "REP").length, theirs = chat.filter((m) => m.from === "CHURCH").length;
    const chatWord = a.kind === "WHATSAPP" ? (chat.length ? ` · chat saved: ${mine} sent, ${theirs} from them` : " · NO CHAT SAVED with this entry") : "";
    console.log(`   ${when(a.created_at)} · ${a.kind}${a.outcome ? " " + a.outcome : ""} · by ${a.actor_email || "?"}${chatWord}${a.note ? ` · note: ${a.note}` : ""}`);
  }
  console.log("");
}
process.exit(0);
