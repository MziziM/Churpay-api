#!/usr/bin/env node
// READ-ONLY. Who was sent a WhatsApp message with the template's sample words in it ("Hi Sipho, Grace Church received
// your gift of 10")? Until 2026-11-23 the WhatsApp copy of a notification was queued without the member's first name
// and the church's name, so WhatsApp filled those places with the samples the template was approved with.
//
// Lists the WhatsApp copies that went out without a first name or a church name: per church and kind of message, how
// many, and the first and last day. With --names it also lists each person (first name and the last 4 digits of the
// number only). Changes nothing and sends nothing.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/whatsapp-sample-words.mjs"
//   … whatsapp-sample-words.mjs --days=120 --names
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const days = Number(arg("days")) || 90;
const names = process.argv.includes("--names");
const day = (d) => new Date(d).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric" });

const BAD = `o.channel = 'WHATSAPP' and o.status = 'SENT' and o.created_at > now() - ($1 || ' days')::interval
  and (coalesce(o.payload_json->'data'->>'firstName', '') = '' or coalesce(o.payload_json->'data'->>'churchName', '') = '')`;
const groups = await db.any(
  `select c.name as church, lower(o.template_key) as template, count(*)::int as n, count(distinct o.member_id)::int as people,
          min(o.created_at) as first_at, max(o.created_at) as last_at
     from notification_outbox o left join churches c on c.id = o.church_id
    where ${BAD}
    group by c.name, lower(o.template_key) order by max(o.created_at) desc`, [String(days)]);
const total = groups.reduce((a, g) => a + g.n, 0);
console.log(`${total} WhatsApp message(s) in the last ${days} days went out without a first name or a church name.\n`);
for (const g of groups) console.log(`${g.church || "(no church)"} · ${g.template} · ${g.n} message(s) to ${g.people} ${g.people === 1 ? "person" : "people"} · ${day(g.first_at)} to ${day(g.last_at)}`);
if (names && total) {
  const rows = await db.any(
    `select c.name as church, lower(o.template_key) as template, o.created_at, split_part(coalesce(m.full_name, ''), ' ', 1) as first_name,
            right(regexp_replace(coalesce(o.to_phone, ''), '\\D', '', 'g'), 4) as last4
       from notification_outbox o left join churches c on c.id = o.church_id left join members m on m.id = o.member_id
      where ${BAD} order by o.created_at desc limit 200`, [String(days)]);
  console.log("");
  for (const r of rows) console.log(`${day(r.created_at)} · ${r.church || "-"} · ${r.template} · ${r.first_name || "?"} …${r.last4 || "?"}`);
}
process.exit(0);
