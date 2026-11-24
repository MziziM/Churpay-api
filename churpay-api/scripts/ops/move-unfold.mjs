#!/usr/bin/env node
// Gives back the people a move folded into somebody else. (Founder 2026-11-24, Faith Tabernacle: 106 members in
// the files, 15 sat under a relative who shares their phone number or email.) Importing the files again does not
// help: the move remembers "this source person is that member" and links them the same way.
//
// For the church's LATEST move this finds every person linked to a member with a different first name, forgets
// that link, removes a group place the relative was given in the person's name (only where the relative has no
// place of their own in that group), and sets the person, their details and their group places back to "ready".
// Then the admin opens People › Migration, opens that move and presses "Carry on importing": each person comes
// across as their own member, without the shared phone or email.
//
// Dry run by default: it prints what it would do. --apply does it. People named "test …" are left alone.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/move-unfold.mjs --church='Faith Tabernacle'"
//   … move-unfold.mjs --church='Faith Tabernacle' --apply
import { db } from "../../src/db.js";
import { sameFirstName } from "../../src/routes.migrations.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const apply = process.argv.includes("--apply");
const church = arg("church");
if (!church) { console.error("Name the church: --church='part of the name' or --church=JOINCODE"); process.exit(2); }
const churches = await db.any(`select id, name, join_code from churches where upper(join_code) = upper($1) or name ilike '%' || $1 || '%' order by name limit 3`, [church]);
if (churches.length !== 1) { console.log(churches.length ? `More than one church matches: ${churches.map((c) => c.name).join(", ")}. Use the join code.` : "No church matches that."); process.exit(0); }
const c = churches[0];
const b = await db.oneOrNone(`select * from church_import_batches where church_id = $1 and status <> 'UNDONE' order by created_at desc limit 1`, [c.id]);
if (!b) { console.log(`${c.name}: no move on record.`); process.exit(0); }
console.log(`${c.name} (${c.join_code || "-"}) · move "${b.name}" from ${b.source}, ${new Date(b.created_at).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg" })}`);

const result = await db.tx(async (t) => {
  const people = await t.any(
    `select r.id, r.external_id, r.payload->>'fullName' as name, r.target_id, m.full_name as "savedAs"
       from church_import_rows r join members m on m.id = r.target_id
      where r.batch_id = $1 and r.entity = 'person' and r.status in ('EXISTING', 'APPLIED') order by r.ordinal`, [b.id]);
  const folded = people.filter((p) => !sameFirstName(p.savedAs, p.name));
  const skipped = folded.filter((p) => /^test\b/i.test(p.name));
  const todo = folded.filter((p) => !/^test\b/i.test(p.name));
  let places = 0, rows = 0;
  for (const p of todo) {
    // the relative's own source IDs in this move (same member, same first name)
    const own = people.filter((x) => x.target_id === p.target_id && sameFirstName(x.savedAs, x.name)).map((x) => x.external_id);
    const mine = await t.any(
      `select r.id, r.entity, r.external_id, r.status, r.target_id, r.payload->>'groupId' as "groupId"
         from church_import_rows r where r.batch_id = $1 and r.entity in ('profile', 'group_member', 'child') and (r.payload->>'personId') = $2`, [b.id, p.external_id]);
    console.log(`   ${p.name} (${p.external_id}) sits under ${p.savedAs} → becomes their own member · ${mine.filter((x) => x.entity === "profile").length} details, ${mine.filter((x) => x.entity === "group_member").length} group place(s)`);
    for (const r of mine) {
      if (r.entity === "group_member" && r.target_id) {
        // was this place made for the relative in this person's name? Only if the relative has no own row for the group.
        const relativeHasOwn = own.length ? await t.oneOrNone(
          `select 1 from church_import_rows x where x.batch_id = $1 and x.entity = 'group_member' and (x.payload->>'groupId') = $2 and (x.payload->>'personId') = any($3::text[]) limit 1`, [b.id, r.groupId, own]) : null;
        const place = await t.oneOrNone(`select id from church_group_members where id = $1 and church_id = $2 and member_pk = $3`, [r.target_id, c.id, p.target_id]);
        if (place && !relativeHasOwn) {
          places += 1;
          console.log(`      ${p.savedAs} was put in a group for ${p.name}; that place is removed and made again for ${p.name}`);
          if (apply) await t.none(`delete from church_group_members where id = $1 and church_id = $2`, [place.id, c.id]);
        }
      }
      rows += 1;
      if (apply) {
        await t.none(`delete from church_external_records where church_id = $1 and source = $2 and entity = $3 and external_id = $4`, [c.id, b.source, r.entity, r.external_id]);
        await t.none(`update church_import_rows set status = 'PENDING', error = null, target_table = null, target_id = null, after_snapshot = null where id = $1`, [r.id]);
      }
    }
    rows += 1;
    if (apply) {
      await t.none(`delete from church_external_records where church_id = $1 and source = $2 and entity = 'person' and external_id = $3`, [c.id, b.source, p.external_id]);
      await t.none(`update church_import_rows set status = 'PENDING', error = null, target_table = null, target_id = null, after_snapshot = null where id = $1`, [p.id]);
    }
  }
  if (apply && todo.length) await t.none(`update church_import_batches set status = 'RUNNING', updated_at = now() where id = $1`, [b.id]);
  return { todo: todo.length, skipped, places, rows };
});
for (const s of result.skipped) console.log(`   left alone: ${s.name} (${s.external_id}) under ${s.savedAs}, a test row`);
if (!result.todo) console.log("   nobody is folded into somebody else. Nothing to do.");
else if (apply) console.log(`\nDone: ${result.todo} people and ${result.rows} records set back to ready${result.places ? `, ${result.places} wrong group place(s) removed` : ""}.\nNow: People › Migration, open "${b.name}", press "Carry on importing".`);
else console.log(`\nDry run: ${result.todo} people would be set back to ready (${result.rows} records${result.places ? `, ${result.places} wrong group place(s) removed` : ""}). Nothing was changed. Add --apply to do it.`);
process.exit(0);
