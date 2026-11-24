#!/usr/bin/env node
// Puts what a move brought from the old app into the member form's own fields. (Founder 2026-11-24, Faith
// Tabernacle: "the form is not complete becuase the information on excel is not on member".) Members moved before
// this fix have their sheet's columns saved on the profile where no screen shows them. For each such member this
// fills gender, ID number, address, occupation, join date, emergency contact and baptism where the field is still
// EMPTY, and adds the columns that have no field of their own (marital status, title…) as lines in Notes. A field
// somebody has already filled in is never changed.
//
// Dry run by default: it prints what it would fill and which columns go to Notes. --apply does it.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/move-fill-profiles.mjs --church='Faith Tabernacle'"
//   … move-fill-profiles.mjs --church='Faith Tabernacle' --apply
import { db } from "../../src/db.js";
import { profileFieldsFrom, PROFILE_MOVE_COLUMNS } from "../../src/move-profile-fields.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const apply = process.argv.includes("--apply");
const church = arg("church");
if (!church) { console.error("Name the church: --church='part of the name' or --church=JOINCODE"); process.exit(2); }
const churches = await db.any(`select id, name, join_code from churches where upper(join_code) = upper($1) or name ilike '%' || $1 || '%' order by name limit 3`, [church]);
if (churches.length !== 1) { console.log(churches.length ? `More than one church matches: ${churches.map((c) => c.name).join(", ")}. Use the join code.` : "No church matches that."); process.exit(0); }
const c = churches[0];
const profiles = await db.any(
  `select p.id, p.custom_fields as custom, p.notes, ${PROFILE_MOVE_COLUMNS.map((x) => `p.${x}::text as ${x}`).join(", ")}
     from church_member_profiles p join members m on m.id = p.member_pk and m.deleted_at is null
    where p.church_id = $1 and p.custom_fields is not null and p.custom_fields <> '{}'::jsonb`, [c.id]);
console.log(`${c.name} (${c.join_code || "-"}) · ${profiles.length} members carry details from a move`);

const filled = {}, noteKinds = {};
let touched = 0, tidied = 0;
await db.tx(async (t) => {
  for (const p of profiles) {
    const moved = profileFieldsFrom(p.custom || {});
    const sets = [], values = [p.id];
    for (const col of PROFILE_MOVE_COLUMNS) {
      const now = String(p[col] ?? "").trim();
      const empty = !now || (col === "baptism_status" && now === "UNKNOWN");
      if (moved.columns[col] == null || !empty) continue;
      values.push(moved.columns[col]);
      sets.push(`${col} = $${values.length}${col === "baptism_status" ? "::baptism_status" : col.endsWith("_date") ? "::date" : ""}`);
      filled[col] = (filled[col] || 0) + 1;
    }
    // a line an earlier run put in Notes for a column that now has its own field (Career → Occupation) comes out again
    const before = String(p.notes || "");
    // …and so do the lines for details that now show as their own box on the member form
    const have = before.split("\n").filter((line) => !moved.inFields.includes(line.trim()) && !moved.notes.includes(line.trim())).join("\n").trim();
    const fresh = [];
    for (const label of Object.keys(moved.extras)) noteKinds[label] = (noteKinds[label] || 0) + 1;
    if (have !== before) tidied += 1;
    if (fresh.length || have !== before) { values.push([have.trim(), ...fresh].filter(Boolean).join("\n").slice(0, 5000)); sets.push(`notes = $${values.length}`); }
    if (!sets.length) continue;
    touched += 1;
    if (apply) await t.none(`update church_member_profiles set ${sets.join(", ")}, updated_at = now() where id = $1`, values);
  }
});
const word = { gender: "Gender", identification_number: "ID number", occupation: "Occupation", join_date: "Join date", address_line1: "Address", suburb: "Suburb", city: "City", province: "Province", postal_code: "Postal code", whatsapp_number: "WhatsApp number", tax_reference: "Tax reference", emergency_contact_name: "Emergency contact", emergency_contact_phone: "Emergency phone", emergency_contact_relation: "Emergency relation", baptism_status: "Baptism", baptism_date: "Baptism date" };
console.log("   fields filled where empty:");
for (const [col, n] of Object.entries(filled)) console.log(`      ${word[col] || col}: ${n} members`);
if (!Object.keys(filled).length) console.log("      none");
console.log("   details that show as their own box on the member form:");
for (const [kind, n] of Object.entries(noteKinds).sort((a, b) => b[1] - a[1])) console.log(`      ${kind}: ${n} members`);
if (!Object.keys(noteKinds).length) console.log("      none");
if (tidied) console.log(`   Notes lines taken out again because the detail now has its own box: ${tidied} members`);
console.log(apply ? `\nDone: ${touched} members updated.` : `\nDry run: ${touched} members would be updated. Nothing was changed. Add --apply to do it.`);
process.exit(0);
