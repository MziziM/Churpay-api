// Move one child (a church_household_children row) from one parent profile to another in the same church, with the
// parent/child family link that goes with it. First used 2026-10-19: Boteng from the founder's admin profile (082) to
// his pastor profile (065) — he keeps two records on purpose and the app uses the pastor one.
//
//   node scripts/ops/move-household-child.mjs --child <row id> --from <member id> --to <member id>           (shows only)
//   node scripts/ops/move-household-child.mjs --child <row id> --from <member id> --to <member id> --apply   (changes)
//
// Past check-ins keep their history; nothing else on either profile changes.
import { db } from "../../src/db.js";

const arg = (name) => { const i = process.argv.indexOf(`--${name}`); return i > 0 ? String(process.argv[i + 1] || "").trim() : ""; };
const apply = process.argv.includes("--apply");
const childRow = arg("child"), from = arg("from"), to = arg("to");
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
if (![childRow, from, to].every((v) => UUID.test(v)) || from === to) {
  console.error("Usage: --child <row id> --from <member id> --to <member id> [--apply]");
  process.exit(2);
}

const child = await db.oneOrNone(`select id, church_id, child_name, child_member_pk, parent_member_pk, active from church_household_children where id = $1`, [childRow]);
if (!child) { console.error("No such child row."); process.exit(1); }
if (child.parent_member_pk !== from) { console.error(`That child row belongs to ${child.parent_member_pk}, not ${from}. Nothing changed.`); process.exit(1); }
const people = await db.any(`select id, full_name, left(coalesce(phone, ''), 3) || '…' as phone, role from members where id = any($1) and church_id = $2`, [[from, to], child.church_id]);
const who = (id) => people.find((p) => p.id === id);
if (!who(to)) { console.error("The new parent is not a member of the same church. Nothing changed."); process.exit(1); }
const already = await db.oneOrNone(`select id from church_household_children where church_id = $1 and parent_member_pk = $2 and child_member_pk is not distinct from $3 and active`, [child.church_id, to, child.child_member_pk]);
if (already && child.child_member_pk) { console.error(`${who(to).full_name} already has this child (${already.id}). Nothing changed.`); process.exit(1); }
const links = child.child_member_pk ? await db.any(
  `select id, member_pk, related_member_pk, relationship_type from church_family_relationships
    where church_id = $1 and active and ((member_pk = $2 and related_member_pk = $3) or (member_pk = $3 and related_member_pk = $2))`,
  [child.church_id, from, child.child_member_pk]) : [];

console.log(`Child: ${child.child_name} (${child.id})`);
console.log(`From:  ${who(from)?.full_name} ${who(from)?.phone} ${who(from)?.role}`);
console.log(`To:    ${who(to).full_name} ${who(to).phone} ${who(to).role}`);
console.log(`Family links that move with the child: ${links.map((l) => l.relationship_type).join(", ") || "none"}`);
if (!apply) { console.log("Shown only. Add --apply to make the change."); process.exit(0); }

await db.tx(async (t) => {
  await t.none(`update church_household_children set parent_member_pk = $1, updated_at = now() where id = $2 and parent_member_pk = $3`, [to, child.id, from]);
  for (const l of links) {
    if (l.member_pk === from) await t.none(`update church_family_relationships set member_pk = $1, updated_by = $1, updated_at = now() where id = $2`, [to, l.id]);
    else await t.none(`update church_family_relationships set related_member_pk = $1, updated_by = $1, updated_at = now() where id = $2`, [to, l.id]);
  }
});
// every active parent of this child: by the child's own member record, or just this row when the child has none
const now = await db.any(`select m.full_name, left(coalesce(m.phone, ''), 3) || '…' as phone, m.role from church_household_children c join members m on m.id = c.parent_member_pk
  where c.church_id = $1 and c.active and (c.id = $3 or ($2::uuid is not null and c.child_member_pk = $2))`, [child.church_id, child.child_member_pk, child.id]);
console.log(`Moved. ${child.child_name} now belongs to: ${now.map((p) => `${p.full_name} ${p.phone} ${p.role}`).join("; ")}`);
process.exit(0);
