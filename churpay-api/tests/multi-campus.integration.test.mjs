import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";

const MULTI_CAMPUS_DB_TESTS_ENABLED =
  String(process.env.TEST_MULTICAMPUS_INTEGRATION_ENABLED || "0") === "1" && !!process.env.DATABASE_URL;

let db = null;

if (MULTI_CAMPUS_DB_TESTS_ENABLED) {
  ({ db } = await import("../src/db.js"));
  test.after(async () => {
    await db.close();
  });
}

async function createChurchFixture(prefix) {
  const joinCode = `MC${crypto.randomBytes(4).toString("hex").toUpperCase()}`;
  const name = `${prefix}-${Date.now()}`;
  try {
    return await db.one(
      `
      insert into churches (name, join_code, active, created_at)
      values ($1,$2,true,now())
      returning id
      `,
      [name, joinCode]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    return db.one(
      `
      insert into churches (name, join_code, created_at)
      values ($1,$2,now())
      returning id
      `,
      [name, joinCode]
    );
  }
}

async function cleanupChurchFixture(churchId) {
  const id = String(churchId || "").trim();
  if (!id) return;
  await db.none("delete from church_checkins where church_id=$1", [id]);
  await db.none("delete from church_attendance_records where church_id=$1", [id]);
  await db.none("delete from church_services where church_id=$1", [id]);
  await db.none("delete from church_campuses where church_id=$1", [id]);
  await db.none("delete from churches where id=$1", [id]);
}

if (!MULTI_CAMPUS_DB_TESTS_ENABLED) {
  test(
    "multi-campus DB integration skipped (set TEST_MULTICAMPUS_INTEGRATION_ENABLED=1 and DATABASE_URL)",
    { skip: true },
    () => {}
  );
} else {
  test("all-campus queries include NULL campus while specific campus is strict", async () => {
    const church = await createChurchFixture("multi-campus-scope");
    const churchId = church.id;

    try {
      const main = await db.one(
        `
        insert into church_campuses (church_id, name, code, status, created_at, updated_at)
        values ($1,'Main Campus','MAIN','ACTIVE',now(),now())
        returning id
        `,
        [churchId]
      );
      const east = await db.one(
        `
        insert into church_campuses (church_id, name, code, status, created_at, updated_at)
        values ($1,'East Campus','EAST','ACTIVE',now(),now())
        returning id
        `,
        [churchId]
      );

      await db.none(
        `
        insert into church_services (church_id, campus_id, service_name, service_date, published, created_by, updated_by)
        values
          ($1,null,'Legacy Null Campus Service',current_date,true,null,null),
          ($1,$2,'East Campus Service',current_date,true,null,null)
        `,
        [churchId, east.id]
      );

      const allRows = await db.manyOrNone(
        `
        select id, campus_id
        from church_services
        where church_id=$1
        `,
        [churchId]
      );
      assert.equal(allRows.length, 2);
      assert.equal(allRows.some((row) => row.campus_id === null), true);
      assert.equal(allRows.some((row) => row.campus_id === east.id), true);

      const scopedRows = await db.manyOrNone(
        `
        select id, campus_id
        from church_services
        where church_id=$1 and campus_id=$2
        `,
        [churchId, east.id]
      );
      assert.equal(scopedRows.length, 1);
      assert.equal(scopedRows[0]?.campus_id, east.id);

      // Main campus can exist while legacy rows remain NULL.
      assert.ok(main.id);
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });

  test("campus uniqueness is scoped per church (code + case-insensitive name)", async () => {
    const church = await createChurchFixture("multi-campus-unique");
    const churchId = church.id;

    try {
      await db.none(
        `
        insert into church_campuses (church_id, name, code, status, created_at, updated_at)
        values ($1,'North Campus','NORTH','ACTIVE',now(),now())
        `,
        [churchId]
      );

      let duplicateCodeError = null;
      try {
        await db.none(
          `
          insert into church_campuses (church_id, name, code, status, created_at, updated_at)
          values ($1,'Another Name','NORTH','ACTIVE',now(),now())
          `,
          [churchId]
        );
      } catch (err) {
        duplicateCodeError = err;
      }
      assert.equal(duplicateCodeError?.code, "23505");

      let duplicateNameError = null;
      try {
        await db.none(
          `
          insert into church_campuses (church_id, name, code, status, created_at, updated_at)
          values ($1,'north campus','NORTH2','ACTIVE',now(),now())
          `,
          [churchId]
        );
      } catch (err) {
        duplicateNameError = err;
      }
      assert.equal(duplicateNameError?.code, "23505");
    } finally {
      await cleanupChurchFixture(churchId);
    }
  });
}

