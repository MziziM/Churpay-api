#!/usr/bin/env node
import "dotenv/config";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import bcrypt from "bcryptjs";
import { db } from "../src/db.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    const raw = argv[i];
    if (!raw.startsWith("--")) continue;

    const keyValue = raw.slice(2);
    const eq = keyValue.indexOf("=");
    if (eq >= 0) {
      const key = keyValue.slice(0, eq);
      const value = keyValue.slice(eq + 1);
      out[key] = value;
      continue;
    }

    const key = keyValue;
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[key] = "true";
      continue;
    }

    out[key] = next;
    i += 1;
  }
  return out;
}

function normalizeEmail(input) {
  if (!input) return null;
  const normalized = String(input).trim().toLowerCase();
  return normalized || null;
}

function normalizePhone(input) {
  if (!input) return null;
  const normalized = String(input).trim();
  return normalized || null;
}

function normalizeJoinCode(input) {
  if (!input) return null;
  const normalized = String(input).trim().toUpperCase();
  return normalized || null;
}

async function runMigrations() {
  const migrationsDir = path.resolve(__dirname, "..", "migrations");
  const files = (await fs.readdir(migrationsDir)).filter((file) => file.endsWith(".sql")).sort();

  for (const file of files) {
    const sql = await fs.readFile(path.join(migrationsDir, file), "utf8");
    if (!sql.trim()) continue;
    await db.none(sql);
    console.log(`[seed-admin] applied migration: ${file}`);
  }
}

async function upsertChurch(t, churchName, joinCode) {
  const existing = await t.oneOrNone(
    "select id, name, join_code from churches where lower(name)=lower($1::text) limit 1",
    [churchName]
  );

  if (!existing) {
    return t.one(
      `insert into churches (name, join_code)
       values ($1::text, coalesce($2::text, 'CH' || upper(substr(md5(random()::text), 1, 6))))
       returning id, name, join_code`,
      [churchName, joinCode]
    );
  }

  if (joinCode && existing.join_code !== joinCode) {
    return t.one(
      "update churches set join_code=$1::text where id=$2::uuid returning id, name, join_code",
      [joinCode, existing.id]
    );
  }

  if (!existing.join_code) {
    return t.one(
      `update churches
       set join_code = coalesce($1::text, 'CH' || upper(substr(md5(random()::text), 1, 6)))
       where id = $2::uuid
       returning id, name, join_code`,
      [joinCode, existing.id]
    );
  }

  return existing;
}

async function upsertAdminMember(t, { adminName, adminPhone, adminEmail, adminPasswordHash, churchId }) {
  const existing = await t.oneOrNone(
    `select id, full_name, phone, email, role, church_id
     from members
     where (coalesce($1::text, '') <> '' and phone::text = $1::text)
        or (coalesce($2::text, '') <> '' and lower(email::text) = lower($2::text))
     limit 1`,
    [adminPhone, adminEmail]
  );

  if (!existing) {
    return t.one(
      `insert into members (full_name, phone, email, password_hash, role, church_id)
       values ($1::text, $2::text, $3::text, $4::text, 'admin', $5::uuid)
       returning id, full_name, phone, email, role, church_id`,
      [adminName, adminPhone, adminEmail, adminPasswordHash, churchId]
    );
  }

  return t.one(
    `update members
     set full_name = $1::text,
         phone = $2::text,
         email = $3::text,
         password_hash = $4::text,
         role = 'admin',
         church_id = $5::uuid
     where id = $6::uuid
     returning id, full_name, phone, email, role, church_id`,
    [adminName, adminPhone, adminEmail, adminPasswordHash, churchId, existing.id]
  );
}

async function upsertMember(t, { fullName, phone, email, passwordHash, role = "member", churchId }) {
  const existing = await t.oneOrNone(
    `select id
     from members
     where (coalesce($1::text, '') <> '' and phone::text = $1::text)
        or (coalesce($2::text, '') <> '' and lower(email::text) = lower($2::text))
     limit 1`,
    [phone, email]
  );

  if (!existing) {
    return t.one(
      `insert into members (full_name, phone, email, password_hash, role, church_id)
       values ($1::text, $2::text, $3::text, $4::text, $5::text, $6::uuid)
       returning id, full_name, phone, email, role, church_id`,
      [fullName, phone, email, passwordHash, role, churchId]
    );
  }

  return t.one(
    `update members
     set full_name=$1::text,
         phone=$2::text,
         email=$3::text,
         password_hash=$4::text,
         role=$5::text,
         church_id=$6::uuid,
         updated_at=now()
     where id=$7::uuid
     returning id, full_name, phone, email, role, church_id`,
    [fullName, phone, email, passwordHash, role, churchId, existing.id]
  );
}

async function upsertFund(t, { churchId, code, name }) {
  const normalizedCode = String(code || "").trim().toLowerCase();
  const existing = await t.oneOrNone(
    `select id, code, name, active
     from funds
     where church_id=$1::uuid and lower(code)=lower($2::text)
     limit 1`,
    [churchId, normalizedCode]
  );

  if (!existing) {
    return t.one(
      `insert into funds (church_id, code, name, active)
       values ($1::uuid, $2::text, $3::text, true)
       returning id, code, name, active`,
      [churchId, normalizedCode, name]
    );
  }

  return t.one(
    `update funds
     set name=$1::text, active=true
     where id=$2::uuid
     returning id, code, name, active`,
    [name, existing.id]
  );
}

async function upsertDemoProject(t, { churchId, fundId, adminId }) {
  const slug = "new-childrens-church-wing";
  const existing = await t.oneOrNone(
    `select id from church_projects where lower(slug)=lower($1::text) limit 1`,
    [slug]
  );
  const values = [
    churchId,
    fundId,
    "New children's church wing",
    slug,
    "Help Grace Family Church complete a safe, joyful children's ministry wing for Sunday services and midweek discipleship.",
    "Grace Family Church is preparing a dedicated children's wing with classrooms, check-in space, storage, and a small worship area. Every gift helps create a safer and warmer place for families to grow.",
    "https://images.unsplash.com/photo-1509099836639-18ba1795216d?auto=format&fit=crop&w=1200&q=80",
    900000,
    adminId,
  ];

  if (!existing) {
    return t.one(
      `insert into church_projects (
         church_id, fund_id, title, slug, summary, story, cover_image_url,
         target_amount, currency, status, visibility, starts_at, ends_at,
         approved_at, approved_by, created_by, created_at, updated_at
       )
       values (
         $1::uuid, $2::uuid, $3::text, $4::text, $5::text, $6::text, $7::text,
         $8::numeric, 'ZAR', 'APPROVED', 'PUBLIC', now() - interval '30 days',
         now() + interval '180 days', now() - interval '21 days', $9::uuid, $9::uuid,
         now() - interval '24 days', now()
       )
       returning id, title, slug`,
      values
    );
  }

  return t.one(
    `update church_projects
     set church_id=$1::uuid,
         fund_id=$2::uuid,
         title=$3::text,
         summary=$5::text,
         story=$6::text,
         cover_image_url=$7::text,
         target_amount=$8::numeric,
         currency='ZAR',
         status='APPROVED',
         visibility='PUBLIC',
         starts_at=coalesce(starts_at, now() - interval '30 days'),
         ends_at=now() + interval '180 days',
         approved_at=coalesce(approved_at, now() - interval '21 days'),
         approved_by=$9::uuid,
         created_by=coalesce(created_by, $9::uuid),
         updated_at=now()
     where id=$10::uuid
     returning id, title, slug`,
    [...values, existing.id]
  );
}

async function upsertDemoGift(t, { churchId, fundId, giver, amount, daysAgo, index }) {
  const mPaymentId = `DEMO-GFC-${String(index).padStart(2, "0")}`;
  const providerPaymentId = `SIM-DEMO-${String(index).padStart(2, "0")}`;
  const createdAt = new Date(Date.now() - daysAgo * 24 * 60 * 60 * 1000);
  const platformFeeAmount = Number((2.5 + amount * 0.015).toFixed(2));
  const amountGross = Number((amount + platformFeeAmount).toFixed(2));
  const superadminCutAmount = Number((platformFeeAmount * 0.4).toFixed(2));

  const intent = await t.oneOrNone(
    `select id from payment_intents where m_payment_id=$1::text limit 1`,
    [mPaymentId]
  );
  const intentValues = [
    churchId,
    fundId,
    amount,
    giver.full_name,
    giver.phone,
    giver.email,
    providerPaymentId,
    mPaymentId,
    platformFeeAmount,
    amountGross,
    superadminCutAmount,
    createdAt,
  ];

  const savedIntent = intent
    ? await t.one(
        `update payment_intents
         set church_id=$1::uuid,
             fund_id=$2::uuid,
             amount=$3::numeric,
             currency='ZAR',
             member_name=$4::text,
             member_phone=$5::text,
             payer_name=$4::text,
             payer_phone=$5::text,
             payer_email=$6::text,
             payer_type='member',
             status='PAID',
             provider='simulated',
             provider_payment_id=$7::text,
             item_name='Grace Family Church demo gift',
             platform_fee_amount=$9::numeric,
             platform_fee_pct=0.015,
             platform_fee_fixed=2.5,
             amount_gross=$10::numeric,
             superadmin_cut_amount=$11::numeric,
             superadmin_cut_pct=0.4,
             channel='demo_seed',
             updated_at=now(),
             created_at=$12::timestamptz
         where id=$13::uuid
         returning id`,
        [...intentValues, intent.id]
      )
    : await t.one(
        `insert into payment_intents (
           church_id, fund_id, amount, currency, member_name, member_phone,
           payer_name, payer_phone, payer_email, payer_type, status, provider,
           provider_payment_id, m_payment_id, item_name, platform_fee_amount,
           platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount,
           superadmin_cut_pct, channel, created_at, updated_at
         )
         values (
           $1::uuid, $2::uuid, $3::numeric, 'ZAR', $4::text, $5::text,
           $4::text, $5::text, $6::text, 'member', 'PAID', 'simulated',
           $7::text, $8::text, 'Grace Family Church demo gift', $9::numeric,
           0.015, 2.5, $10::numeric, $11::numeric, 0.4, 'demo_seed',
           $12::timestamptz, now()
         )
         returning id`,
        intentValues
      );

  const tx = await t.oneOrNone(
    `select id from transactions where payment_intent_id=$1::uuid limit 1`,
    [savedIntent.id]
  );
  const txValues = [
    churchId,
    fundId,
    savedIntent.id,
    amount,
    platformFeeAmount,
    amountGross,
    superadminCutAmount,
    giver.full_name,
    giver.phone,
    giver.email,
    mPaymentId,
    providerPaymentId,
    createdAt,
  ];

  if (tx) {
    return t.one(
      `update transactions
       set church_id=$1::uuid,
           fund_id=$2::uuid,
           amount=$4::numeric,
           platform_fee_amount=$5::numeric,
           platform_fee_pct=0.015,
           platform_fee_fixed=2.5,
           amount_gross=$6::numeric,
           superadmin_cut_amount=$7::numeric,
           superadmin_cut_pct=0.4,
           payer_name=$8::text,
           payer_phone=$9::text,
           payer_email=$10::text,
           payer_type='member',
           reference=$11::text,
           channel='demo_seed',
           provider='simulated',
           provider_payment_id=$12::text,
           created_at=$13::timestamptz
       where id=$14::uuid
       returning id`,
      [...txValues, tx.id]
    );
  }

  return t.one(
    `insert into transactions (
       church_id, fund_id, payment_intent_id, amount, platform_fee_amount,
       platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount,
       superadmin_cut_pct, payer_name, payer_phone, payer_email, payer_type,
       reference, channel, provider, provider_payment_id, created_at
     )
     values (
       $1::uuid, $2::uuid, $3::uuid, $4::numeric, $5::numeric,
       0.015, 2.5, $6::numeric, $7::numeric, 0.4, $8::text, $9::text,
       $10::text, 'member', $11::text, 'demo_seed', 'simulated', $12::text,
       $13::timestamptz
     )
     returning id`,
    txValues
  );
}

async function seedDemoData({ skipMigrations = false } = {}) {
  if (process.env.NODE_ENV === "production") {
    throw new Error("Refusing to seed demo data with NODE_ENV=production");
  }
  if (String(process.env.DEMO_SEED_CONFIRM || "").trim() !== "YES") {
    throw new Error("Set DEMO_SEED_CONFIRM=YES to seed demo data");
  }

  if (!skipMigrations) {
    await runMigrations();
  } else {
    console.log("[seed-admin] skipping migrations by request");
  }

  const pastorPassword = process.env.DEMO_PASTOR_PASSWORD || "DemoPastor123!";
  const giverPassword = process.env.DEMO_GIVER_PASSWORD || "DemoGiver123!";
  const [pastorHash, giverHash] = await Promise.all([
    bcrypt.hash(pastorPassword, 10),
    bcrypt.hash(giverPassword, 10),
  ]);

  const result = await db.tx(async (t) => {
    const church = await upsertChurch(t, "Grace Family Church", "GFC-DEMO");
    const pastor = await upsertMember(t, {
      fullName: "Pastor Grace Demo",
      phone: "+27000001001",
      email: "pastor@gracefamily.demo",
      passwordHash: pastorHash,
      role: "admin",
      churchId: church.id,
    });
    const giver = await upsertMember(t, {
      fullName: "Nomsa Demo",
      phone: "+27000001002",
      email: "giver@gracefamily.demo",
      passwordHash: giverHash,
      role: "member",
      churchId: church.id,
    });
    const tithe = await upsertFund(t, { churchId: church.id, code: "tithe", name: "Tithe" });
    const building = await upsertFund(t, { churchId: church.id, code: "building", name: "Building fund" });
    const missions = await upsertFund(t, { churchId: church.id, code: "missions", name: "Missions" });
    const project = await upsertDemoProject(t, { churchId: church.id, fundId: building.id, adminId: pastor.id });

    const gifts = [
      { fundId: building.id, amount: 180000, daysAgo: 2 },
      { fundId: building.id, amount: 125000, daysAgo: 6 },
      { fundId: building.id, amount: 93400, daysAgo: 11 },
      { fundId: building.id, amount: 82000, daysAgo: 18 },
      { fundId: building.id, amount: 72000, daysAgo: 28 },
      { fundId: building.id, amount: 60000, daysAgo: 42 },
      { fundId: tithe.id, amount: 2500, daysAgo: 4 },
      { fundId: tithe.id, amount: 1800, daysAgo: 13 },
      { fundId: tithe.id, amount: 3200, daysAgo: 24 },
      { fundId: missions.id, amount: 1500, daysAgo: 7 },
      { fundId: missions.id, amount: 2200, daysAgo: 16 },
      { fundId: missions.id, amount: 1000, daysAgo: 35 },
    ];

    for (let i = 0; i < gifts.length; i += 1) {
      await upsertDemoGift(t, {
        churchId: church.id,
        fundId: gifts[i].fundId,
        giver,
        amount: gifts[i].amount,
        daysAgo: gifts[i].daysAgo,
        index: i + 1,
      });
    }

    return { church, pastor, giver, funds: { tithe, building, missions }, project, pastorPassword, giverPassword };
  });

  console.log("\n[seed-admin] demo seed complete");
  console.log(`[seed-admin] church: ${result.church.name} (${result.church.id})`);
  console.log(`[seed-admin] join code: ${result.church.join_code}`);
  console.log(`[seed-admin] pastor/admin login: ${result.pastor.email} / ${result.pastorPassword}`);
  console.log(`[seed-admin] giver login: ${result.giver.email} / ${result.giverPassword}`);
  console.log(`[seed-admin] project: ${result.project.title} (${result.project.slug})`);
}

function printUsage() {
  console.log(`
Usage:
  npm run seed:admin -- \\
    --church-name "Great Commission Church of Christ" \\
    --join-code "GCCOC-1234" \\
    --admin-name "Admin Test" \\
    --admin-phone "0710000000" \\
    --admin-email "admin@test.com" \\
    --admin-password "test123"

Options:
  --demo             Seed a full demo church. Requires DEMO_SEED_CONFIRM=YES and NODE_ENV!=production
  --church-name      Required church name (or SEED_CHURCH_NAME)
  --join-code        Optional join code (or SEED_JOIN_CODE)
  --admin-name       Required admin full name (or SEED_ADMIN_NAME)
  --admin-phone      Optional if admin-email is provided (or SEED_ADMIN_PHONE)
  --admin-email      Optional if admin-phone is provided (or SEED_ADMIN_EMAIL)
  --admin-password   Required password >= 6 chars (or SEED_ADMIN_PASSWORD)
  --skip-migrations  Use "true" to skip running migrations first
  --help             Show this help
`);
}

async function main() {
  const args = parseArgs(process.argv.slice(2));

  if (args.help === "true" || args.help === true) {
    printUsage();
    return;
  }

  const skipMigrations = String(args["skip-migrations"] || "").toLowerCase() === "true";
  if (String(args.demo || "").toLowerCase() === "true") {
    await seedDemoData({ skipMigrations });
    return;
  }

  const churchName = String(args["church-name"] || process.env.SEED_CHURCH_NAME || "").trim();
  const joinCode = normalizeJoinCode(args["join-code"] || process.env.SEED_JOIN_CODE || null);
  const adminName = String(args["admin-name"] || process.env.SEED_ADMIN_NAME || "").trim();
  const adminPhone = normalizePhone(args["admin-phone"] || process.env.SEED_ADMIN_PHONE || null);
  const adminEmail = normalizeEmail(args["admin-email"] || process.env.SEED_ADMIN_EMAIL || null);
  const adminPassword = String(args["admin-password"] || process.env.SEED_ADMIN_PASSWORD || "");

  if (!churchName) throw new Error("church-name is required");
  if (!adminName) throw new Error("admin-name is required");
  if (!adminPhone && !adminEmail) throw new Error("admin-phone or admin-email is required");
  if (!adminPassword || adminPassword.length < 6) throw new Error("admin-password must be at least 6 characters");

  if (!skipMigrations) {
    await runMigrations();
  } else {
    console.log("[seed-admin] skipping migrations by request");
  }

  const adminPasswordHash = await bcrypt.hash(adminPassword, 10);

  const result = await db.tx(async (t) => {
    const church = await upsertChurch(t, churchName, joinCode);
    const admin = await upsertAdminMember(t, {
      adminName,
      adminPhone,
      adminEmail,
      adminPasswordHash,
      churchId: church.id,
    });

    return { church, admin };
  });

  console.log("\n[seed-admin] done");
  console.log(`[seed-admin] church: ${result.church.name} (${result.church.id})`);
  console.log(`[seed-admin] join code: ${result.church.join_code || "(none)"}`);
  console.log(`[seed-admin] admin: ${result.admin.full_name} (${result.admin.id})`);
  console.log(`[seed-admin] admin role: ${result.admin.role}`);
  console.log(`[seed-admin] admin church_id: ${result.admin.church_id}`);
}

main()
  .catch((err) => {
    console.error("[seed-admin] failed", err?.message || err);
    printUsage();
    process.exitCode = 1;
  })
  .finally(async () => {
    await db.close().catch(() => {});
  });
