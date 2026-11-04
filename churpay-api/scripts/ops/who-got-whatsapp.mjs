// READ-ONLY. Which WhatsApp messages went to one phone number, from which church and which person's record, and which
// people anywhere carry that number (2026-11-04: the founder got "Hi Sipho, Grace Church received your gift…" and is
// not Sipho). Prints only what's needed to trace it: no other phone numbers or emails.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/who-got-whatsapp.mjs 0821234567 [--days=7]
import { db } from "../../src/db.js";

const digits = String(process.argv[2] || "").replace(/\D/g, "");
const last9 = digits.slice(-9);
const days = Number((process.argv.find((a) => a.startsWith("--days=")) || "--days=7").slice(7)) || 7;
if (last9.length !== 9) { console.error("Give the phone number that got the message, e.g. 0821234567"); process.exit(2); }
const same = (col) => `right(regexp_replace(coalesce(${col}, ''), '\\D', '', 'g'), 9) = $1`;

try {
  const msgs = await db.manyOrNone(
    `select o.created_at, o.status, o.template_key, c.name church, m.full_name member_name, m.id member_id,
            (o.member_id is null) typed_at_checkout, o.payload_json->'vars'->>'amount' amount, o.payload_json->'vars'->>'firstName' first_name,
            o.payload_json->'vars'->>'reference' reference
       from notification_outbox o
       join churches c on c.id = o.church_id
       left join members m on m.id = o.member_id
      where o.channel = 'WHATSAPP' and o.created_at > now() - make_interval(days => $2)
        and (${same("o.to_phone")} or ${same("m.phone")})
      order by o.created_at desc limit 50`, [last9, days]);
  console.log(`WhatsApp messages to …${last9.slice(-4)} in the last ${days} days: ${msgs.length}`);
  for (const r of msgs) {
    console.log(`  ${r.created_at.toISOString().slice(0, 16).replace("T", " ")}  ${r.status}  ${r.template_key}  church: ${r.church}` +
      `  to: ${r.member_name ? `${r.member_name} (member ${r.member_id})` : `"${r.first_name}" (phone typed at checkout, not a member record)`}` +
      `${r.amount ? `  amount: ${r.amount}` : ""}${r.reference ? `  ref: ${r.reference}` : ""}`);
  }
  const people = await db.manyOrNone(
    `select m.id, m.full_name, m.role, c.name church, m.created_at, m.deleted_at is not null removed
       from members m left join churches c on c.id = m.church_id
      where ${same("m.phone")} order by m.created_at`, [last9]);
  console.log(`\nPeople whose record has this number: ${people.length}`);
  for (const p of people) console.log(`  ${p.full_name}  ${p.role || ""}  church: ${p.church || "none"}  added ${p.created_at.toISOString().slice(0, 10)}${p.removed ? "  (removed)" : ""}  id ${p.id}`);
} catch (err) {
  console.error("check failed:", err?.message || err);
  process.exit(1);
}
process.exit(0);
