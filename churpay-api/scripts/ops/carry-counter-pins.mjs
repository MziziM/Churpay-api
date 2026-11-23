#!/usr/bin/env node
// Ushers and counters who lost their PIN in a merge get it back. Until 2026-11-23 a merge closed the duplicate record
// and left its counter PIN on it, so when the PIN had been set on the record that was closed, the person kept had none
// and the kiosk and the card machine stopped offering them (Lesedi Makhene, The Great Commission Church of Christ).
//
// For every merge that was not undone: if the closed record has a PIN and the person it was merged into (followed
// through any later merges to the record that is open today) has none, the same PIN is put on that person. It is the
// PIN they already know. Nobody who has a PIN is touched, and no PIN is printed.
//
// Dry run by default: it lists who would get their PIN back and changes nothing. Add --apply to do it.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/carry-counter-pins.mjs"
//   … carry-counter-pins.mjs --apply
import { db } from "../../src/db.js";

const apply = process.argv.includes("--apply");
const merges = await db.any(
  `select mm.id, mm.church_id, mm.kept_member_pk, mm.merged_member_pk, mm.created_at, c.name as church,
          d.full_name as closed_name, d.counter_pin_hash as pin
     from member_merges mm
     join churches c on c.id = mm.church_id
     join members d on d.id = mm.merged_member_pk
    where mm.undone_at is null and d.deleted_at is not null and d.counter_pin_hash is not null
    order by mm.created_at`
);
// follow a kept record through later merges to the one that is open today
async function openRecord(pk, churchId) {
  for (let hops = 0; hops < 12; hops += 1) {
    const m = await db.oneOrNone(`select id, full_name, member_id, deleted_at, coalesce(account_type, 'PERSONAL') as account_type, (counter_pin_hash is not null) as has_pin from members where id = $1 and church_id = $2`, [pk, churchId]);
    if (!m) return null;
    if (!m.deleted_at) return m;
    const next = await db.oneOrNone(`select kept_member_pk from member_merges where merged_member_pk = $1 and church_id = $2 and undone_at is null order by created_at desc limit 1`, [pk, churchId]);
    if (!next) return null;
    pk = next.kept_member_pk;
  }
  return null;
}
let given = 0;
const done = new Set();
for (const g of merges) {
  const person = await openRecord(g.kept_member_pk, g.church_id);
  if (!person) { console.log(`${g.church}: ${g.closed_name}: the record kept is not open any more, left alone.`); continue; }
  if (person.account_type !== "PERSONAL") { console.log(`${g.church}: ${person.full_name}: the record kept is a church or device login, left alone.`); continue; }
  if (person.has_pin || done.has(person.id)) continue; // they have a PIN: nothing to do
  done.add(person.id);
  console.log(`${g.church}: ${person.full_name} (${person.member_id || "no member ID"}) ${apply ? "gets" : "would get"} the PIN back from the record closed on ${new Date(g.created_at).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric" })}.`);
  if (apply) {
    const r = await db.result(`update members set counter_pin_hash = $2, updated_at = now() where id = $1 and deleted_at is null and counter_pin_hash is null`, [person.id, g.pin]);
    if (r.rowCount) given += 1;
  } else given += 1;
}
console.log(`\n${given} ${given === 1 ? "person" : "people"} ${apply ? "got their PIN back." : "would get their PIN back. Nothing was changed: add --apply to do it."}`);
process.exit(0);
