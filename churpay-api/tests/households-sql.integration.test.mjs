// Runs the household membership query for real (inside a rolled-back transaction) on the local *_test database.
// 2026-11-04: the church-walls version of addMembership read $3 as both uuid and text, so Postgres refused it on every
// call ("inconsistent types deduced for parameter $3") and household matching stopped. Text checks can't see that.
// Skipped when there is no local test database (HOUSEHOLDS_SQL_DB to point elsewhere; must be local and *_test).
import test from "node:test";
import assert from "node:assert/strict";
import pg from "pg";
import { householdInternals } from "../src/households.js";

const DB = process.env.HOUSEHOLDS_SQL_DB || "postgresql://localhost:5432/churpay_test";

async function connect() {
  const url = new URL(DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) return null;
  const client = new pg.Client({ connectionString: DB, connectionTimeoutMillis: 2000 });
  try { await client.connect(); return client; } catch { return null; }
}

test("household membership queries run on Postgres and keep church walls", async (t) => {
  const client = await connect();
  if (!client) return t.skip("no local test database");
  const db = {
    none: (sql, params) => client.query(sql, params).then(() => null),
    one: (sql, params) => client.query(sql, params).then((r) => r.rows[0]),
  };
  try {
    const { rows: churches } = await client.query(
      `select church_id::text id, (array_agg(id::text))[1] member from members where church_id is not null group by church_id having count(*) > 0 limit 2`);
    if (churches.length < 2) return t.skip("the local test database needs two churches with people");
    const [a, b] = churches;
    await client.query("begin");
    const household = await householdInternals.createHousehold(db, { churchId: a.id, name: "SQL check", headMemberPk: b.member });
    assert.equal(household.head_member_pk, null, "another church's member can't be the head");
    const count = async () => (await client.query("select count(*)::int n from church_household_members where household_id = $1", [household.id])).rows[0].n;
    await householdInternals.addMembership(db, { householdId: household.id, churchId: a.id, memberPk: b.member, role: "SPOUSE", status: "CONFIRMED" });
    assert.equal(await count(), 0, "another church's member is not added");
    await householdInternals.addMembership(db, { householdId: household.id, churchId: a.id, memberPk: a.member, role: "SPOUSE", status: "SUGGESTED", reason: "address" });
    assert.equal(await count(), 1, "the church's own member is added");
    await householdInternals.addMembership(db, { householdId: household.id, churchId: a.id, memberPk: a.member, role: "HEAD", status: "CONFIRMED" });
    assert.equal(await count(), 1, "adding again updates the same row");
  } finally {
    await client.query("rollback").catch(() => {});
    await client.end().catch(() => {});
  }
});
