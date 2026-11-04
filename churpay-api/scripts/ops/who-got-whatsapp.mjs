// READ-ONLY. Traces a WhatsApp message to its church and to the person's record it was sent for (2026-11-04: the founder
// got "Hi Sipho, Grace Church received your gift…" and is not Sipho). Looks in church_message_log (gift receipts and
// other messages sent through messaging-router) and notification_outbox (notifications with a WhatsApp copy).
// Shows only the last 4 digits of phone numbers and no emails.
//
//   … who-got-whatsapp.mjs --church=Grace [--name=Sipho] [--days=7]   no number needed: what that church sent
//   … who-got-whatsapp.mjs 0821234567 [--days=7]                       everything sent to that number + whose records hold it
// (each run as: node --env-file=/etc/churpay/churpay-api.env scripts/ops/who-got-whatsapp.mjs …)
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const first = String(process.argv[2] || "");
const last9 = first.startsWith("--") ? "" : first.replace(/\D/g, "").slice(-9);
const days = Number(arg("days")) || 7;
const church = arg("church");
const name = arg("name");
if (last9.length !== 9 && !church) { console.error("Give --church=Grace (and maybe --name=Sipho), or the phone number that got the message"); process.exit(2); }

const digits = (col) => `regexp_replace(coalesce(${col}, ''), '\\D', '', 'g')`;
const when = (d) => new Date(d).toISOString().slice(0, 16).replace("T", " ");
const who = (r) => (r.member_name ? `record: ${r.member_name} (member ${r.member_id})` : "no member record (phone typed at checkout)");

try {
  if (church) {
    const churches = await db.manyOrNone("select id, name from churches where name ilike '%' || $1 || '%' order by name", [church]);
    console.log(`Churches named like "${church}": ${churches.map((c) => c.name).join(", ") || "none"}`);
    if (!churches.length) {
      console.log("\nNo Churpay church has that name, so the message did not come from Churpay's live system.");
      process.exit(0);
    }
  }
  const filter = church
    ? { sql: "c.name ilike '%' || $2 || '%' and ($3 = '' or m.full_name ilike $3 || '%')", params: [church, name] }
    : { sql: `(right(${digits("l.to_phone")}, 9) = $2 or right(${digits("m.phone")}, 9) = $2)`, params: [last9] };
  const log = await db.manyOrNone(
    `select l.sent_at at, l.status, l.template_key, c.name church, m.full_name member_name, m.id member_id, right(${digits("coalesce(l.to_phone, m.phone)")}, 4) phone_end
       from church_message_log l join churches c on c.id = l.church_id left join members m on m.id = l.member_pk
      where l.channel = 'WHATSAPP' and l.sent_at > now() - make_interval(days => $1) and ${filter.sql}
      order by l.sent_at desc limit 50`, [days, ...filter.params]);
  const outbox = await db.manyOrNone(
    `select l.created_at at, l.status, l.template_key, c.name church, m.full_name member_name, m.id member_id, right(${digits("coalesce(l.to_phone, m.phone)")}, 4) phone_end
       from notification_outbox l join churches c on c.id = l.church_id left join members m on m.id = l.member_id
      where l.channel = 'WHATSAPP' and l.created_at > now() - make_interval(days => $1) and ${filter.sql}
      order by l.created_at desc limit 50`, [days, ...filter.params]);
  const rows = [...log, ...outbox].sort((a, b) => new Date(b.at) - new Date(a.at));
  console.log(`\nWhatsApp messages in the last ${days} days${church ? ` from churches like "${church}"${name ? ` to people named ${name}…` : ""}` : ` to …${last9.slice(-4)}`}: ${rows.length}`);
  for (const r of rows) console.log(`  ${when(r.at)}  ${r.status}  ${r.template_key || "-"}  ${r.church}  phone …${r.phone_end}  ${who(r)}`);

  if (last9.length === 9) {
    const people = await db.manyOrNone(
      `select m.id, m.full_name, m.role, c.name church, m.created_at, m.deleted_at is not null removed
         from members m left join churches c on c.id = m.church_id
        where right(${digits("m.phone")}, 9) = $1 order by m.created_at`, [last9]);
    console.log(`\nPeople whose record has this number: ${people.length}`);
    for (const p of people) console.log(`  ${p.full_name}  ${p.role || ""}  church: ${p.church || "none"}  added ${p.created_at.toISOString().slice(0, 10)}${p.removed ? "  (removed)" : ""}  id ${p.id}`);
  } else if (rows.length) {
    console.log("\nIs one of those phone endings yours? That line is the message you got.");
  }
} catch (err) {
  console.error("check failed:", err?.message || err);
  process.exit(1);
}
process.exit(0);
