#!/usr/bin/env node
// Removes one church login (an admin sign-in that belongs to the church, not to a person) by its email address.
// Without --apply it only shows what would be removed. Refuses a person's own account, a kiosk, and the church's
// last working admin login. The login is switched off, its password and passkeys are ended, and the address is freed.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/remove-church-login.mjs 'faith tabernacle' old@example.com"
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/remove-church-login.mjs 'faith tabernacle' old@example.com --apply"
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import { db } from "../../src/db.js";

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const words = args.filter((a) => !a.startsWith("--"));
const email = String(words.find((a) => a.includes("@")) || "").trim().toLowerCase();
const q = words.filter((a) => !a.includes("@")).join(" ").trim();
if (q.length < 3 || !email) { console.error("Usage: remove-church-login.mjs <part of the church's name> <the login's email> [--apply]"); process.exit(1); }

const rows = await db.any(
  `select m.id, m.full_name, m.email, m.role, m.account_type, m.email_verified, m.church_id, c.name as church
     from members m join churches c on c.id = m.church_id
    where c.name ilike $1 and lower(m.email) = $2 and m.deleted_at is null`, ["%" + q + "%", email]);
if (!rows.length) { console.log("No login with that email at a church with that name."); process.exit(0); }
if (rows.length > 1) { console.log("More than one match; give more of the church's name."); process.exit(1); }
const r = rows[0];
if (String(r.account_type || "").toUpperCase() !== "OFFICE") { console.log(`Not removed: ${r.full_name} is ${r.account_type || "a person's own account"}, not a church login.`); process.exit(1); }
const others = await db.one(
  `select count(*)::int as n from members where church_id = $1 and id <> $2 and lower(role) = 'admin' and deleted_at is null
      and login_disabled_at is null and coalesce(email_verified, false) = true`, [r.church_id, r.id]);
if (!others.n) { console.log("Not removed: no other working admin login would be left at this church."); process.exit(1); }
console.log(`${apply ? "Removing" : "Would remove"}: ${r.full_name} · ${r.church} · ${r.email} · ${r.email_verified ? "verified" : "never verified"} · ${others.n} other working admin login(s) stay`);
if (!apply) { console.log("\nNothing was changed. Add --apply to remove it."); process.exit(0); }
const hash = await bcrypt.hash(crypto.randomUUID(), 10);
await db.tx(async (t) => {
  await t.none(
    `update members set deleted_at = now(), login_disabled_at = now(), password_hash = $2, email = null, pending_email = null,
            pending_email_token_hash = null, pending_email_expires_at = null, updated_at = now() where id = $1`, [r.id, hash]);
  await t.none("update passkeys set revoked_at = now() where subject_kind = 'MEMBER' and subject_id = $1 and revoked_at is null", [String(r.id)]).catch(() => null);
  await t.none("update church_login_holders set ended_at = now() where login_member_pk = $1 and ended_at is null", [r.id]);
  await t.none("insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,null,$2,$3,$4::jsonb)", [r.church_id, "CHURCH_LOGIN_REMOVED", r.id, JSON.stringify({ email: r.email, by: "ops script" })]);
});
console.log("Removed.");
process.exit(0);
