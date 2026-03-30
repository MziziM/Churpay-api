import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";
import bcrypt from "bcryptjs";

const DB_ENABLED =
  String(process.env.TEST_IDENTITY_CLAIM_INTEGRATION_ENABLED || "0") === "1" &&
  !!process.env.DATABASE_URL &&
  !!process.env.TEST_BASE_URL;

const BASE_URL = String(process.env.TEST_BASE_URL || "").replace(/\/+$/, "");

let db = null;

if (DB_ENABLED) {
  ({ db } = await import("../src/db.js"));
  test.after(async () => {
    await db.close();
  });
}

async function postJson(path, body) {
  const response = await fetch(`${BASE_URL}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  const text = await response.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch (_err) {
    json = null;
  }
  return { status: response.status, json, text };
}

async function hasColumn(tableName, columnName) {
  const row = await db.one(
    `
    select exists (
      select 1
      from information_schema.columns
      where table_schema = 'public'
        and table_name = $1
        and column_name = $2
    ) as exists
    `,
    [tableName, columnName]
  );
  return row?.exists === true;
}

async function createChurchFixture(prefix) {
  const joinCode = `CLM${crypto.randomBytes(4).toString("hex").toUpperCase()}`;
  const name = `${prefix}-${Date.now()}`;
  try {
    return await db.one(
      `
      insert into churches (name, join_code, active, created_at)
      values ($1,$2,true,now())
      returning id, join_code as "joinCode"
      `,
      [name, joinCode]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    return db.one(
      `
      insert into churches (name, join_code, created_at)
      values ($1,$2,now())
      returning id, join_code as "joinCode"
      `,
      [name, joinCode]
    );
  }
}

async function cleanupFixture({ churchId, memberId }) {
  if (memberId) {
    await db.none("delete from church_member_profiles where member_pk=$1", [memberId]).catch(() => {});
    await db.none("delete from members where id=$1", [memberId]).catch(() => {});
  }
  if (churchId) {
    await db.none("delete from church_campuses where church_id=$1", [churchId]).catch(() => {});
    await db.none("delete from churches where id=$1", [churchId]).catch(() => {});
  }
}

if (!DB_ENABLED) {
  test(
    "identity claim integration skipped (set TEST_IDENTITY_CLAIM_INTEGRATION_ENABLED=1 with DATABASE_URL and TEST_BASE_URL)",
    { skip: true },
    () => {}
  );
} else {
  test("register claims existing unclaimed member profile in same church", async () => {
    const profileClaimExists = await hasColumn("members", "profile_claimed_at");
    const profileClaimSourceExists = await hasColumn("members", "profile_claim_source");
    assert.equal(profileClaimExists, true, "profile_claimed_at column is missing; run migrations first");
    assert.equal(profileClaimSourceExists, true, "profile_claim_source column is missing; run migrations first");

    const church = await createChurchFixture("identity-claim");
    const churchId = church.id;
    let memberId = null;
    const phone = `07${Math.floor(Math.random() * 9_000_000 + 1_000_000)}`;
    const email = `claim-${Date.now()}-${Math.floor(Math.random() * 10000)}@example.test`;

    try {
      const placeholderHash = await bcrypt.hash(crypto.randomUUID(), 10);
      const inserted = await db.one(
        `
        insert into members (
          full_name,
          phone,
          email,
          password_hash,
          role,
          church_id,
          profile_claimed_at,
          profile_claim_source,
          created_at,
          updated_at
        )
        values ($1,$2,$3,$4,'member',$5,null,'IMPORTED',now(),now())
        returning id
        `,
        ["Imported Profile", phone, email, placeholderHash, churchId]
      );
      memberId = inserted.id;

      const registerRes = await postJson("/api/auth/register", {
        fullName: "Claimed By App User",
        dateOfBirth: "1992-10-21",
        phone,
        email,
        emailConfirm: email,
        password: "Claim@2026",
        joinCode: church.joinCode,
        acceptTerms: true,
        acceptCookies: true,
      });

      assert.equal(registerRes.status, 200);
      assert.equal(registerRes.json?.claimedProfile, true);
      assert.equal(registerRes.json?.ok, true);

      const countRow = await db.one(
        `
        select count(*)::int as count
        from members
        where church_id=$1
          and phone=$2
          and lower(email)=lower($3)
        `,
        [churchId, phone, email]
      );
      assert.equal(Number(countRow?.count || 0), 1);

      const updated = await db.one(
        `
        select
          id,
          full_name as "fullName",
          profile_claimed_at as "profileClaimedAt",
          profile_claim_source as "profileClaimSource"
        from members
        where id=$1
        `,
        [memberId]
      );

      assert.equal(updated.id, memberId);
      assert.equal(updated.fullName, "Claimed By App User");
      assert.ok(updated.profileClaimedAt);
      assert.equal(updated.profileClaimSource, "CLAIMED");
    } finally {
      await cleanupFixture({ churchId, memberId });
    }
  });
}
