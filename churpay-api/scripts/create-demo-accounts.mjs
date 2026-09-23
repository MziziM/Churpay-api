#!/usr/bin/env node
// Sign-ins for sales reps on the practice church: one portal admin and three kiosk devices (door, kids, visitor).
// Safe to run again: it finds the same accounts and gives them fresh credentials, printed once at the end.
//
//   node scripts/create-demo-accounts.mjs            # uses the church marked is_demo, else the one named "Demo Church"
//   node scripts/create-demo-accounts.mjs --church-id <uuid>
import "dotenv/config";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import { db } from "../src/db.js";
import { normalizeDeviceUsername, normalizeDevicePin } from "../src/device-credentials.js";

const ADMIN_EMAIL = "demo.admin@churpay.com";
const ADMIN_NAME = "Demo Admin";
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

async function main() {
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
  console.log("Portal  https://api.churpay.com/admin/beta.html");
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
