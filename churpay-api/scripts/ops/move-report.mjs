#!/usr/bin/env node
// READ-ONLY. What happened in a church's move from another app? (Founder 2026-11-24: "faith tabernacle has imported
// but only 56 are showing out of 106".) For each move of the church: how many records of each kind were brought
// across, linked to someone already there, or need a look; the people who were folded into another member because
// they share a phone number or email; and the reasons on the records that need a look. It changes nothing.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/move-report.mjs --church='Faith Tabernacle'"
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const church = arg("church");
if (!church) { console.error("Name the church: --church='part of the name' or --church=JOINCODE"); process.exit(2); }
const churches = await db.any(`select id, name, join_code from churches where upper(join_code) = upper($1) or name ilike '%' || $1 || '%' order by name limit 5`, [church]);
if (!churches.length) { console.log("No church matches that."); process.exit(0); }
const first = (x) => String(x || "").toLowerCase().replace(/[^a-z0-9]+/g, " ").trim().split(" ")[0] || "";
for (const c of churches) {
  const members = await db.one(`select count(*)::int as n, count(*) filter (where member_id like 'IMP-%')::int as moved from members where church_id = $1 and deleted_at is null`, [c.id]);
  console.log(`${c.name} (${c.join_code || "-"}) · ${members.n} members now, ${members.moved} of them brought across by a move`);
  const batches = await db.any(`select id, name, source, status, created_at from church_import_batches where church_id = $1 order by created_at desc limit 6`, [c.id]);
  if (!batches.length) { console.log("   no move on record. If members were loaded, it was through People › Members › Import members, which skips a row whose phone or email is already on a member.\n"); continue; }
  for (const b of batches) {
    console.log(`\n   ${b.name} · from ${b.source} · ${b.status} · ${new Date(b.created_at).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg" })}`);
    const counts = await db.any(`select entity, status, count(*)::int as n from church_import_rows where batch_id = $1 group by 1, 2 order by 1, 2`, [b.id]);
    const by = {};
    for (const r of counts) (by[r.entity] ||= []).push(`${r.n} ${r.status.toLowerCase()}`);
    for (const [entity, list] of Object.entries(by)) console.log(`      ${entity}: ${list.join(", ")}`);
    const people = await db.any(
      `select r.external_id, r.status, r.payload->>'fullName' as name, r.target_id, m.full_name as "savedAs"
         from church_import_rows r left join members m on m.id = r.target_id
        where r.batch_id = $1 and r.entity = 'person' order by r.ordinal`, [b.id]);
    const folded = people.filter((p) => p.status === "EXISTING" && p.savedAs && first(p.savedAs) !== first(p.name));
    console.log(`      people in the files: ${people.length} · saved as their own member: ${people.filter((p) => p.status === "APPLIED").length} · linked to a member with the same first name: ${people.filter((p) => p.status === "EXISTING").length - folded.length} · FOLDED INTO SOMEBODY ELSE (shared phone or email): ${folded.length}`);
    for (const p of folded.slice(0, 60)) console.log(`         ${p.name} → sits under ${p.savedAs}`);
    if (folded.length > 60) console.log(`         … and ${folded.length - 60} more`);
    const errors = await db.any(`select entity, error, count(*)::int as n from church_import_rows where batch_id = $1 and status = 'ERROR' group by 1, 2 order by 3 desc limit 12`, [b.id]);
    if (errors.length) { console.log("      need a look:"); for (const e of errors) console.log(`         ${e.n} × ${e.entity}: ${e.error}`); }
  }
  console.log("");
}
process.exit(0);
