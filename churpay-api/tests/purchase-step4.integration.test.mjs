// Purchase gaps step 4 (founder 2026-11-10): suppliers fill in their own details, supplier documents with expiry,
// standing orders, the contracts register and its reminders. Rules and wiring always; the reminder job runs on a
// rolled-back transaction in the local test database when it is reachable.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import pg from "pg";
import { monthsCovered, standingTotal, standingRoom, contractActBy, contractState, SUPPLIER_DOC_KINDS } from "../src/purchase-rules.js";

test("a standing order is approved by the most it can cost over its term", () => {
  assert.equal(monthsCovered("2026-01-01", "2026-12-31"), 12);
  assert.equal(monthsCovered("2026-11-15", "2026-11-30"), 1);
  assert.equal(monthsCovered("2026-11-01", "2027-10-31"), 12);
  assert.equal(monthsCovered("bad", "2026-01-01"), 0);
  assert.equal(standingTotal(1500, "2026-11-01", "2027-10-31"), 18000, "R1 500 a month for a year needs the R10 000+ approvals");
  assert.equal(standingRoom(3500, 1200), 2300);
  assert.equal(standingRoom(3500, 4000), 0);
});

test("a contract asks for action on its notice day", () => {
  assert.equal(contractActBy("2027-01-31", 60), "2026-12-02");
  assert.equal(contractActBy(null, 30), null);
  assert.equal(contractState({ endsOn: "2027-01-31", noticeDays: 60 }, "2026-12-05"), "ACT_NOW");
  assert.equal(contractState({ endsOn: "2027-01-31", noticeDays: 60 }, "2026-11-10"), "SOON");
  assert.equal(contractState({ endsOn: "2027-06-30", noticeDays: 30 }, "2026-11-10"), "OK");
  assert.equal(contractState({ endsOn: "2026-10-01" }, "2026-11-10"), "ENDED");
  assert.equal(contractState({ endsOn: null }, "2026-11-10"), "OPEN");
  assert.equal(contractState({ endsOn: "2027-06-30", status: "ENDED" }, "2026-11-10"), "ENDED");
  assert.equal(Object.keys(SUPPLIER_DOC_KINDS).length, 5);
});

test("wiring: routes, supplier page, portal, the 07:15 job", async () => {
  const read = (rel) => readFile(new URL("../" + rel, import.meta.url), "utf8");
  const routes = await read("src/routes.purchase.js");
  for (const path of ["/admin/purchase/suppliers/:id/details-link", "/admin/purchase/suppliers/:id/documents", "/admin/purchase/standing", "/admin/purchase/standing/:id/decide", "/admin/purchase/standing/:id/call-off", "/admin/purchase/contracts"]) {
    assert.ok(routes.includes(`"${path}"`), path);
  }
  assert.match(routes, /Attach your bank letter with the bank account\./, "a supplier's bank account comes with its letter");
  assert.match(routes, /pending_bank=\$2::jsonb, pending_bank_by=null/, "the supplier's account waits for a church person");
  assert.match(routes, /That is more than is left this month/);
  assert.match(routes, /You set this up, so someone else must approve it\./);
  const page = await read("public/supplier.html");
  assert.match(page, /id="detailsForm"/);
  assert.match(page, /if \(d\.kind === 'DETAILS'\) \{ showDetails\(d\); return; \}/);
  const portal = await read("public/admin/beta-purchase.js");
  assert.match(portal, /\['standing', 'Standing orders', null\]/);
  assert.match(portal, /\['contracts', 'Contracts', null\]/);
  assert.match(portal, /data-pu-detailslink/);
  const index = await read("src/index.js");
  assert.match(index, /scheduleDailySast\(run, 7, 15\);/);
  assert.match(index, /startPurchaseRemindersLoop\(\);/);
});

const DB_URL = process.env.FINANCE_CLOSE_DB_URL || "postgresql://localhost:5432/churpay_test";
test("the reminder job tells the office once about a contract and an expiring document", async (t) => {
  const client = new pg.Client({ connectionString: DB_URL, connectionTimeoutMillis: 1500 });
  try { await client.connect(); } catch { t.skip("local test database not reachable"); return; }
  const ok = await client.query("select to_regclass('church_contracts') is not null as ok");
  if (!ok.rows[0].ok) { await client.end(); t.skip("migration not applied"); return; }
  const db = {
    any: (q, p) => client.query(q, p).then((r) => r.rows),
    manyOrNone: (q, p) => client.query(q, p).then((r) => r.rows),
    none: (q, p) => client.query(q, p).then(() => undefined),
    one: (q, p) => client.query(q, p).then((r) => { if (r.rows.length !== 1) throw new Error("Expected 1 row"); return r.rows[0]; }),
    oneOrNone: (q, p) => client.query(q, p).then((r) => r.rows[0] || null),
  };
  try {
    await client.query("begin");
    // only this test's rows count: everything else is already reminded for the run
    await client.query("update church_contracts set reminded_for = ends_on");
    await client.query("update church_supplier_documents set reminded_at = now()");
    const church = (await client.query("select id from churches limit 1")).rows[0].id;
    const sup = (await client.query("insert into church_suppliers (church_id, name) values ($1, 'Reminder Test Supplier') returning id", [church])).rows[0].id;
    await client.query("insert into church_contracts (church_id, title, ends_on, notice_days) values ($1, 'Copier lease', '2027-01-31', 60)", [church]);
    await client.query("insert into church_contracts (church_id, title, ends_on, notice_days) values ($1, 'Far away', '2028-01-31', 30)", [church]);
    await client.query("insert into church_supplier_documents (church_id, supplier_id, kind, filename, mime_type, document, expires_on) values ($1,$2,'TAX_CLEARANCE','tc.pdf','application/pdf','x','2026-12-10')", [church, sup]);
    const sent = [];
    process.env.DATABASE_URL = process.env.DATABASE_URL || DB_URL; // the modules it loads open the pool; the job itself uses this transaction
    const { runPurchaseReminders } = await import("../src/purchase-reminders.js");
    const first = await runPurchaseReminders({ db, today: "2026-12-05", send: async (m) => { sent.push(m); } });
    if (first.skipped && !first.churches) { t.skip("the test church has no Purchase"); return; }
    assert.equal(first.contracts, 1, "only the contract whose notice day has come");
    assert.equal(first.documents, 1);
    assert.ok(sent.length >= 1, "the office was emailed");
    assert.match(sent[0].subject, /1 contract to act on and 1 supplier document expiring/);
    assert.match(sent[0].text || sent[0].html, /Copier lease/);
    const again = await runPurchaseReminders({ db, today: "2026-12-06", send: async (m) => { sent.push(m); } });
    assert.equal(again.contracts + again.documents, 0, "told once");
  } finally {
    await client.query("rollback").catch(() => {});
    await client.end();
  }
});
