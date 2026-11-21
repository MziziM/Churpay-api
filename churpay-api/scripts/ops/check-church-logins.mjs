#!/usr/bin/env node
// Who can sign in at this church, and why someone cannot? Read-only: finds the church by part of its name and lists
// its pastors, admins, office and device logins with what sign-in needs (an email, a password, a verified address,
// no lock after wrong tries). Changes nothing and prints no password.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/check-church-logins.mjs 'saint'"
import { db } from "../../src/db.js";

const STAFF = ["admin", "owner", "super", "accountant", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "volunteer", "usher", "teacher", "prayer_team_lead", "secretary"];
const q = String(process.argv.slice(2).join(" ") || "").trim();
if (q.length < 3) { console.error("Usage: check-church-logins.mjs <part of the church's name>"); process.exit(1); }

const churches = await db.any(`select id, name, join_code from churches where name ilike $1 order by name limit 8`, ["%" + q + "%"]);
if (!churches.length) { console.log(`No church has "${q}" in its name.`); process.exit(0); }

for (const c of churches) {
  console.log(`\n== ${c.name}${c.join_code ? " (" + c.join_code + ")" : ""}`);
  const rows = await db.any(
    `select m.id, m.full_name, m.email, m.phone, m.role, m.account_type, m.email_verified, m.deleted_at, m.updated_at,
            (m.password_hash is not null and m.password_hash <> '') as has_password,
            to_jsonb(m)->>'pending_email' as pending_email,
            to_jsonb(p)->>'staff_title' as staff_title
       from members m left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
      where m.church_id = $1
        and (lower(coalesce(m.role, 'member')) = any($2) or coalesce(m.account_type, 'PERSONAL') in ('OFFICE', 'DEVICE')
             or coalesce(to_jsonb(p)->>'staff_title', '') ilike '%pastor%')
      order by (lower(coalesce(m.role, '')) = 'pastor') desc, m.account_type nulls first, m.full_name`,
    [c.id, STAFF]
  );
  if (!rows.length) { console.log("   No pastor, admin or church login found."); continue; }
  const emailCount = new Map();
  for (const r of rows) if (r.email) emailCount.set(r.email.toLowerCase(), (emailCount.get(r.email.toLowerCase()) || 0) + 1);
  for (const r of rows) {
    const email = String(r.email || "").toLowerCase();
    const lock = email ? await db.oneOrNone("select failure_count, locked_until from auth_identifier_attempts where identifier_key = $1", ["email:" + email]).catch(() => null) : null;
    // the same address on a record at ANY church: sign-in by email uses one of them, which may not be this one
    const elsewhere = email ? await db.any(`select m.full_name, m.role, m.account_type, c.name as church from members m left join churches c on c.id = m.church_id where lower(m.email) = $1 and m.id <> $2 and m.deleted_at is null`, [email, r.id]) : [];
    const problems = [];
    if (r.deleted_at) problems.push("REMOVED");
    if (!r.email) problems.push("NO EMAIL on this record");
    if (!r.has_password) problems.push("NO PASSWORD set");
    if (r.email && !r.email_verified) problems.push("email NOT VERIFIED");
    if (r.pending_email) problems.push("email change waiting for a yes: " + r.pending_email);
    if (lock?.locked_until && new Date(lock.locked_until) > new Date()) problems.push(`LOCKED after wrong tries, ${Math.ceil((new Date(lock.locked_until) - Date.now()) / 60000)} min left`);
    else if (lock?.failure_count) problems.push(`${lock.failure_count} wrong tries lately`);
    for (const e of elsewhere) problems.push(`same email also on: ${e.full_name} · ${e.church || "no church"} · ${e.role || "-"} · ${e.account_type || "PERSONAL"}`);
    console.log(`   ${r.full_name} · role ${r.role || "-"}${r.staff_title ? " · " + r.staff_title : ""} · ${r.account_type || "PERSONAL"} · ${r.email || "(no email)"} · ${r.phone ? "has phone" : "no phone"}`);
    console.log(`      ${problems.length ? problems.join("\n      ") : "Nothing in the way of signing in."}`);
  }
}
process.exit(0);
