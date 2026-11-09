// Help a member asks for themselves is the pastor's only (founder 2026-11-09: "help for myself should go to pastor only").
// Runs the real router and SQL on the local *_test database inside a rolled-back transaction; skipped without one.
import test from "node:test";
import assert from "node:assert/strict";
import express from "express";
import pg from "pg";

const DB = process.env.HELP_SQL_DB || "postgresql://localhost:5432/churpay_test";
process.env.DATABASE_URL ||= DB;
const { createChurchHelpRouter } = await import("../src/church-help.js");

async function connect() {
  const url = new URL(DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) return null;
  const client = new pg.Client({ connectionString: DB, connectionTimeoutMillis: 2000 });
  try { await client.connect(); await client.query("select 1 from church_help_requests limit 1"); return client; } catch { await client.end().catch(() => {}); return null; }
}

test("a self request reaches the pastor, never an admin", async (t) => {
  const client = await connect();
  if (!client) return t.skip("no local test database with church_help_requests");
  const q = (sql, params) => client.query(sql, params);
  const db = {
    manyOrNone: (s, p) => q(s, p).then((r) => r.rows),
    oneOrNone: (s, p) => q(s, p).then((r) => r.rows[0] || null),
    one: (s, p) => q(s, p).then((r) => { if (!r.rows[0]) throw new Error("no row"); return r.rows[0]; }),
    none: (s, p) => q(s, p).then(() => null),
  };
  try {
    await q("begin");
    const { rows: [m] } = await q("select id, church_id from members where church_id is not null limit 1");
    if (!m) return t.skip("no members in the test database");
    const ins = (forWhom, title) => q(
      `insert into church_help_requests (church_id, raised_by_member_pk, for_whom, subject_member_pk, title) values ($1,$2,$3,$4,$5) returning id`,
      [m.church_id, m.id, forWhom, forWhom === "SELF" ? m.id : null, title]).then((r) => r.rows[0].id);
    const selfId = await ins("SELF", "School fees for my son");
    const outId = await ins("COMMUNITY", "Two broken windows");

    let role = "admin";
    const app = express(); app.use(express.json());
    const pass = (req, _res, next) => { req.user = { id: m.id, church_id: m.church_id, role }; next(); };
    app.use(createChurchHelpRouter({ db, requireAuth: pass, staff: pass, permission: () => (_req, _res, next) => next(), growth: (_req, _res, next) => next() }));
    const server = app.listen(0); const base = `http://127.0.0.1:${server.address().port}`;
    t.after(() => server.close());
    const list = async () => (await (await fetch(`${base}/admin/church-life/help-requests`)).json()).requests.map((r) => r.id);
    const patch = (id) => fetch(`${base}/admin/church-life/help-requests/${id}`, { method: "PATCH", headers: { "content-type": "application/json" }, body: JSON.stringify({ status: "IN_PROGRESS" }) });

    const adminSees = await list();
    assert.ok(adminSees.includes(outId), "an admin sees a community need");
    assert.ok(!adminSees.includes(selfId), "an admin does not see a member's own request");
    assert.equal((await patch(selfId)).status, 404, "an admin cannot open or change it");

    role = "pastor";
    assert.ok((await list()).includes(selfId), "the pastor sees it");
    assert.equal((await patch(selfId)).status, 200, "the pastor can act on it");
  } finally {
    await q("rollback").catch(() => {});
    await client.end().catch(() => {});
  }
});
