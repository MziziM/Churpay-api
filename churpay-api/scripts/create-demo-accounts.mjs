#!/usr/bin/env node
// Sign-ins for sales reps on the practice church: one portal admin and three kiosk devices (door, kids, visitor).
// Safe to run again: it finds the same accounts and gives them fresh credentials, printed once at the end.
//
//   node scripts/create-demo-accounts.mjs            # uses the church marked is_demo, else the one named "Demo Church"
//   node scripts/create-demo-accounts.mjs --church-id <uuid>
//   node scripts/create-demo-accounts.mjs --member
//        only the reps' member-app login (demo.member@churpay.com): a fresh password, printed once. The admin and
//        kiosk logins are left alone.
//   node scripts/create-demo-accounts.mjs --pastor
//        only the reps' pastor login (demo.pastor@churpay.com) on the seeded pastor Sipho Dlamini (DM-0001), so the
//        pastor tabs show his diary, care and testimonies: a fresh password, printed once. Needs seed-demo-church.mjs
//        first; a seed --reset recreates him without a login, so run --pastor again after one.
//   node scripts/create-demo-accounts.mjs --smoke-member-token <file>
//        only the smoke-test member (demo.smoke@churpay.com, role member): a fresh random password nobody sees, a
//        sign-in, and its token written to <file> (mode 600). The admin and kiosk logins are left alone. Used by
//        scripts/smoke-demo-all.sh so member smoke tests run in the demo church without anyone typing a password.
import "dotenv/config";
import crypto from "node:crypto";
import fs from "node:fs";
import bcrypt from "bcryptjs";
import { db } from "../src/db.js";
import { normalizeDeviceUsername, normalizeDevicePin } from "../src/device-credentials.js";

const ADMIN_EMAIL = "demo.admin@churpay.com";
const ADMIN_NAME = "Demo Admin";
const MEMBER_EMAIL = "demo.member@churpay.com";
const MEMBER_NAME = "Demo Member";
const PASTOR_EMAIL = "demo.pastor@churpay.com";
const SMOKE_MEMBER_EMAIL = "demo.smoke@churpay.com";
const SMOKE_MEMBER_NAME = "Demo Smoke Member";
// Same roles the portal gives each kiosk mode (KIOSK_DEVICE_MODE_ROLE_MAP in routes.payments.js).
const DEVICES = [
  { username: "demo-door", fullName: "Demo kiosk - Door", deviceMode: "DOOR", role: "usher" },
  { username: "demo-kids", fullName: "Demo kiosk - Kids", deviceMode: "KIDS", role: "teacher" },
  { username: "demo-visitor", fullName: "Demo kiosk - Visitor", deviceMode: "VISITOR", role: "usher" },
];

function argValue(name) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1] : null;
}

function makePassword() {
  // Readable aloud to a rep: no 0/O/1/l.
  const alphabet = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let out = "";
  for (let i = 0; i < 12; i += 1) out += alphabet[crypto.randomInt(alphabet.length)];
  return `Demo-${out}`;
}

function makePin() {
  return String(crypto.randomInt(100000, 1000000));
}

async function findDemoChurch(t) {
  const churchId = argValue("church-id");
  if (churchId) {
    return t.one("select id, name, join_code, is_demo from churches where id=$1::uuid", [churchId]);
  }
  const marked = await t.manyOrNone("select id, name, join_code, is_demo from churches where is_demo order by name");
  if (marked.length === 1) return marked[0];
  if (marked.length > 1) throw new Error(`More than one demo church; pass --church-id: ${marked.map((c) => `${c.id} ${c.name}`).join(", ")}`);
  const named = await t.manyOrNone("select id, name, join_code, is_demo from churches where lower(name)='demo church'");
  if (named.length === 1) return named[0];
  throw new Error('No church is marked is_demo and none is named "Demo Church". Pass --church-id <uuid>.');
}

async function upsertAdmin(t, churchId, passwordHash) {
  const existing = await t.oneOrNone("select id, church_id, role from members where lower(email)=lower($1) limit 1", [ADMIN_EMAIL]);
  if (existing && String(existing.church_id) !== String(churchId)) {
    throw new Error(`${ADMIN_EMAIL} already belongs to another church (${existing.church_id}); refusing to move it.`);
  }
  if (existing) {
    await t.none(
      "update members set full_name=$2, password_hash=$3, role='admin', church_id=$4, updated_at=now() where id=$1",
      [existing.id, ADMIN_NAME, passwordHash, churchId]
    );
    return existing.id;
  }
  const row = await t.one(
    "insert into members (full_name, email, password_hash, role, church_id, updated_at) values ($1,$2,$3,'admin',$4,now()) returning id",
    [ADMIN_NAME, ADMIN_EMAIL, passwordHash, churchId]
  );
  return row.id;
}

async function upsertDevice(t, churchId, device, passwordHash) {
  const username = normalizeDeviceUsername(device.username);
  if (!username) throw new Error(`Bad device username ${device.username}`);
  const existing = await t.oneOrNone(
    "select id, church_id, account_type from members where lower(coalesce(username,''))=$1 limit 1",
    [username]
  );
  if (existing && (String(existing.church_id) !== String(churchId) || String(existing.account_type || "").toUpperCase() !== "DEVICE")) {
    throw new Error(`Username ${username} is already used by another account; refusing to take it over.`);
  }
  if (existing) {
    await t.none(
      `update members set full_name=$2, password_hash=$3, role=$4, device_mode=$5, account_type='DEVICE', updated_at=now()
       where id=$1`,
      [existing.id, device.fullName, passwordHash, device.role, device.deviceMode]
    );
    return;
  }
  await t.none(
    `insert into members (full_name, username, password_hash, role, church_id, account_type, device_mode, updated_at)
     values ($1,$2,$3,$4,$5,'DEVICE',$6,now())`,
    [device.fullName, username, passwordHash, device.role, churchId, device.deviceMode]
  );
}

async function smokeMemberToken(file) {
  const password = `${makePassword()}${makePassword()}`;
  const church = await db.tx(async (t) => {
    const found = await findDemoChurch(t);
    if (!found.is_demo) throw new Error(`${found.name} is not marked is_demo; run this script once without flags first.`);
    // the address is ours and never receives mail, so it is marked verified (member sign-in requires it)
    const hash = await bcrypt.hash(password, 10);
    const existing = await t.oneOrNone("select id, church_id, role from members where lower(email)=lower($1) limit 1", [SMOKE_MEMBER_EMAIL]);
    if (existing && String(existing.church_id) !== String(found.id)) {
      throw new Error(`${SMOKE_MEMBER_EMAIL} already belongs to another church (${existing.church_id}); refusing to move it.`);
    }
    if (existing) {
      await t.none(
        "update members set full_name=$2, password_hash=$3, role='member', email_verified=true, email_verified_at=coalesce(email_verified_at, now()), updated_at=now() where id=$1",
        [existing.id, SMOKE_MEMBER_NAME, hash]
      );
    } else {
      await t.none(
        "insert into members (full_name, email, password_hash, role, church_id, email_verified, email_verified_at, updated_at) values ($1,$2,$3,'member',$4,true,now(),now())",
        [SMOKE_MEMBER_NAME, SMOKE_MEMBER_EMAIL, hash, found.id]
      );
    }
    return found;
  });
  const base = String(process.env.BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  const res = await fetch(`${base}/api/auth/login/member`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ identifier: SMOKE_MEMBER_EMAIL, password }),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok || !body?.token) throw new Error(`smoke member sign-in failed (HTTP ${res.status}): ${body?.error || "no token"}`);
  fs.writeFileSync(file, body.token, { mode: 0o600 });
  console.log(`[demo] smoke member ${SMOKE_MEMBER_EMAIL} signed in on ${church.name}; token in ${file}`);
}

// A member of the demo church for the member app. The address is ours and never receives mail, so it is marked
// verified (member sign-in requires it).
async function upsertMember(t, churchId, email, fullName, passwordHash) {
  // the SAME record sign-in picks (findAuthMember in routes.auth.js: staff roles first, then newest id). With two
  // records on one address, a plain "limit 1" changed the other one and the new password never worked (2026-11-12)
  const existing = await t.oneOrNone(
    `select id, church_id from members where lower(email)=lower($1)
     order by case when lower(coalesce(role, 'member')) in (
       'admin','super','accountant','finance','pastor','kids_team','connect_group_leader','comms','volunteer','usher','teacher','prayer_team_lead','secretary'
     ) then 0 else 1 end, id desc
     limit 1`,
    [email]
  );
  if (existing && String(existing.church_id) !== String(churchId)) {
    throw new Error(`${email} already belongs to another church (${existing.church_id}); refusing to move it.`);
  }
  if (existing) {
    await t.none(
      "update members set full_name=$2, password_hash=$3, role='member', email_verified=true, email_verified_at=coalesce(email_verified_at, now()), updated_at=now() where id=$1",
      [existing.id, fullName, passwordHash]
    );
    return existing.id;
  }
  const row = await t.one(
    "insert into members (full_name, email, password_hash, role, church_id, email_verified, email_verified_at, updated_at) values ($1,$2,$3,'member',$4,true,now(),now()) returning id",
    [fullName, email, passwordHash, churchId]
  );
  return row.id;
}

async function memberOnly() {
  const password = makePassword();
  const church = await db.tx(async (t) => {
    const found = await findDemoChurch(t);
    if (!found.is_demo) throw new Error(`${found.name} is not marked is_demo; run this script once without flags first.`);
    await upsertMember(t, found.id, MEMBER_EMAIL, MEMBER_NAME, await bcrypt.hash(password, 10));
    return found;
  });
  console.log(`\nDemo member for ${church.name} (join code ${church.join_code || "-"})\n`);
  console.log("Member app (Churpay app > Sign in)");
  console.log(`  email     ${MEMBER_EMAIL}`);
  console.log(`  password  ${password}\n`);
  console.log("Shown once. Run --member again to issue a new one (the old one stops working).\n");
}

async function pastorOnly() {
  const password = makePassword();
  const { church, pastor } = await db.tx(async (t) => {
    const found = await findDemoChurch(t);
    if (!found.is_demo) throw new Error(`${found.name} is not marked is_demo; run this script once without flags first.`);
    const seeded = await t.oneOrNone(
      "select id, full_name from members where church_id=$1 and member_id='DM-0001' and lower(coalesce(role,''))='pastor' limit 1",
      [found.id]
    );
    if (!seeded) throw new Error("The demo church has no seeded pastor (DM-0001); run scripts/seed-demo-church.mjs first.");
    const other = await t.oneOrNone("select id from members where lower(email)=lower($1) and id<>$2 limit 1", [PASTOR_EMAIL, seeded.id]);
    if (other) {
      // left over from before a seed --reset: the address moves to today's seeded pastor
      const keep = await t.oneOrNone("select church_id, member_id from members where id=$1", [other.id]);
      if (String(keep.church_id) !== String(found.id)) throw new Error(`${PASTOR_EMAIL} belongs to another church; refusing to move it.`);
      await t.none("update members set email=null, updated_at=now() where id=$1", [other.id]);
    }
    // the address is ours and never receives mail, so it is marked verified (sign-in requires it)
    await t.none(
      `update members set email=$2, password_hash=$3, email_verified=true, email_verified_at=coalesce(email_verified_at, now()),
         staff_title=coalesce(nullif(staff_title,''), 'Senior Pastor'), updated_at=now() where id=$1`,
      [seeded.id, PASTOR_EMAIL, await bcrypt.hash(password, 10)]
    );
    return { church: found, pastor: seeded };
  });
  console.log(`\nDemo pastor for ${church.name}: ${pastor.full_name}, Senior Pastor\n`);
  console.log("Churpay app > Sign in (opens the pastor tabs)");
  console.log(`  email     ${PASTOR_EMAIL}`);
  console.log(`  password  ${password}\n`);
  console.log("Shown once. Run --pastor again to issue a new one (the old one stops working), and after any seed --reset.\n");
}

async function main() {
  if (process.argv.includes("--member")) return memberOnly();
  if (process.argv.includes("--pastor")) return pastorOnly();
  const tokenFile = argValue("smoke-member-token");
  if (tokenFile) return smokeMemberToken(tokenFile);
  const adminPassword = makePassword();
  const pins = DEVICES.map(() => makePin());
  if (pins.some((p) => !normalizeDevicePin(p))) throw new Error("PIN generation failed");

  const church = await db.tx(async (t) => {
    const found = await findDemoChurch(t);
    // Keep it off Paystack auto-connect and out of the "can't take gifts" warnings.
    if (!found.is_demo) await t.none("update churches set is_demo=true where id=$1", [found.id]);
    await upsertAdmin(t, found.id, await bcrypt.hash(adminPassword, 10));
    for (let i = 0; i < DEVICES.length; i += 1) {
      await upsertDevice(t, found.id, DEVICES[i], await bcrypt.hash(pins[i], 10));
    }
    return found;
  });

  console.log(`\nDemo accounts for ${church.name} (${church.id}, join code ${church.join_code || "-"})\n`);
  console.log("Portal  https://api.churpay.com/admin/portal");
  console.log(`  email     ${ADMIN_EMAIL}`);
  console.log(`  password  ${adminPassword}\n`);
  console.log("Kiosk (Churpay app > Kiosk sign-in: username + PIN)");
  DEVICES.forEach((d, i) => console.log(`  ${d.deviceMode.padEnd(8)} ${d.username.padEnd(14)} PIN ${pins[i]}`));
  console.log("\nThese are shown once. Run the script again to issue new ones (old ones stop working).\n");
}

main()
  .catch((err) => {
    console.error(err?.message || err);
    process.exitCode = 1;
  })
  .finally(() => db.close());
