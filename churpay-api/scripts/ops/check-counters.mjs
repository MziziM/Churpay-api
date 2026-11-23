#!/usr/bin/env node
// Why is someone not offered as a recorder or witness for a cash count? Read-only: finds the church by part of its
// name, lists who the kiosk and the card machine offer, and for a name you give says which rule keeps each matching
// record out. Changes nothing and prints no PIN.
//
// A person is offered when all four hold: they are in this church, their record has not been removed, it is their own
// account (not a device or a church login), and they have a counter PIN.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/check-counters.mjs 'great commission' lesedi"
import { db } from "../../src/db.js";

const churchQ = String(process.argv[2] || "").trim();
const nameQ = String(process.argv[3] || "").trim();
if (churchQ.length < 3) { console.error("Usage: check-counters.mjs <part of the church's name> [part of a person's name]"); process.exit(1); }
const when = (d) => (d ? new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" }) : "-");

const churches = await db.any(`select id, name, join_code from churches where name ilike $1 order by name limit 8`, ["%" + churchQ + "%"]);
if (!churches.length) { console.log(`No church has "${churchQ}" in its name.`); process.exit(0); }

for (const c of churches) {
  console.log(`\n== ${c.name}${c.join_code ? " (" + c.join_code + ")" : ""}`);
  const offered = await db.any(
    `select full_name, member_id, role from members
      where church_id = $1 and deleted_at is null and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE') and counter_pin_hash is not null
      order by full_name`, [c.id]);
  console.log(`   Offered as recorder or witness (${offered.length}): ${offered.map((r) => r.full_name).join(", ") || "nobody"}`);
  if (!nameQ) continue;
  const people = await db.any(
    `select id, full_name, member_id, role, coalesce(account_type, 'PERSONAL') as account_type, deleted_at, updated_at, created_at,
            (counter_pin_hash is not null) as has_pin
       from members where church_id = $1 and full_name ilike $2 order by deleted_at nulls first, full_name limit 12`, [c.id, "%" + nameQ + "%"]);
  if (!people.length) { console.log(`   Nobody in this church has "${nameQ}" in their name, removed records included.`); continue; }
  for (const m of people) {
    const why = [];
    if (m.deleted_at) why.push(`record removed from the church on ${when(m.deleted_at)}`);
    if (m.account_type !== "PERSONAL") why.push(`it is a ${m.account_type === "OFFICE" ? "church login" : "device login"}, not a person's own account`);
    if (!m.has_pin) why.push("no counter PIN");
    console.log(`   ${m.full_name} · ${m.member_id || "no member ID"} · ${m.role || "member"} · added ${when(m.created_at)} · last changed ${when(m.updated_at)}`);
    console.log(`      ${why.length ? "NOT offered: " + why.join("; ") : "Offered: has a PIN and nothing keeps them out"}`);
    // a merge moves a person onto one record and removes the other; the PIN stays with the record it was set on
    const merges = await db.any(`select to_jsonb(mm) as row from member_merges mm where mm.church_id = $1 and to_jsonb(mm)::text ilike $2 order by mm.created_at desc limit 3`, [c.id, "%" + m.id + "%"]).catch(() => []);
    for (const g of merges) console.log(`      In a merge on ${when(g.row.created_at)}${g.row.undone_at ? " (undone " + when(g.row.undone_at) + ")" : ""}`);
  }
}
process.exit(0);
