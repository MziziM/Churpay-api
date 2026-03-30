import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";

const DB_ENABLED =
  String(process.env.TEST_CHURCH_DONORS_INTEGRATION_ENABLED || "0") === "1" &&
  !!process.env.DATABASE_URL;

let db = null;
let upsertChurchDonor = null;

if (DB_ENABLED) {
  ({ db } = await import("../src/db.js"));
  ({ upsertChurchDonor } = await import("../src/church-donors.js"));
  test.after(async () => {
    await db.close();
  });
}

async function createChurchFixture(prefix) {
  const joinCode = `DNR${crypto.randomBytes(4).toString("hex").toUpperCase()}`;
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

async function cleanupFixture(churchId) {
  if (!churchId) return;
  await db.none("delete from church_donors where church_id=$1", [churchId]).catch(() => {});
  await db.none("delete from churches where id=$1", [churchId]).catch(() => {});
}

async function hasTable(tableName) {
  const row = await db.one(
    `
    select exists (
      select 1
      from information_schema.tables
      where table_schema='public' and table_name=$1
    ) as exists
    `,
    [tableName]
  );
  return row?.exists === true;
}

if (!DB_ENABLED) {
  test(
    "church donor integration skipped (set TEST_CHURCH_DONORS_INTEGRATION_ENABLED=1 with DATABASE_URL)",
    { skip: true },
    () => {}
  );
} else {
  test("upsertChurchDonor dedupes by email then phone and updates totals", async () => {
    assert.equal(await hasTable("church_donors"), true, "church_donors table is missing; run migrations first");

    const church = await createChurchFixture("church-donors");
    const churchId = church.id;

    try {
      const first = await upsertChurchDonor({
        churchId,
        payerName: "Visitor Alpha",
        payerEmail: "donor-alpha@example.test",
        payerPhone: "0711110001",
        amount: 25,
        source: "PUBLIC_GIVE",
      });
      assert.ok(first?.id, "first upsert must return donor row");

      const second = await upsertChurchDonor({
        churchId,
        payerName: "Visitor Alpha Updated",
        payerEmail: "donor-alpha@example.test",
        payerPhone: "0722220002",
        amount: 75,
        source: "EXTERNAL_GIVE",
      });
      assert.equal(second.id, first.id, "same donor email should update existing row");

      const third = await upsertChurchDonor({
        churchId,
        payerName: "Visitor Alpha Phone",
        payerPhone: "0722220002",
        amount: 50,
        source: "CASH",
      });
      assert.equal(third.id, first.id, "same donor phone should update existing row");

      const stored = await db.one(
        `
        select
          id,
          full_name as "fullName",
          email,
          phone,
          giving_count as "givingCount",
          total_given_amount as "totalGivenAmount",
          last_source as "lastSource"
        from church_donors
        where id=$1
        `,
        [first.id]
      );

      assert.equal(stored.id, first.id);
      assert.equal(stored.email, "donor-alpha@example.test");
      assert.equal(stored.phone, "0722220002");
      assert.equal(Number(stored.givingCount || 0), 3);
      assert.equal(Number(stored.totalGivenAmount || 0), 150);
      assert.equal(stored.lastSource, "CASH");
      assert.equal(stored.fullName, "Visitor Alpha Phone");
    } finally {
      await cleanupFixture(churchId);
    }
  });
}

