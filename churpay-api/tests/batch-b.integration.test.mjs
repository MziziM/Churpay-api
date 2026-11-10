// Remaining gaps batch B (founder 2026-11-10 "build them"): supplier credit notes and recurring expenses.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import pg from "pg";
import { amountAfterCredits, nextRecurringDate, firstRecurringDate } from "../src/purchase-rules.js";

test("credit notes lower what is owed, never below nothing", () => {
  assert.equal(amountAfterCredits(1020, 120), 900);
  assert.equal(amountAfterCredits(100, 150), 0);
  assert.equal(amountAfterCredits(99.99, 0.01), 99.98);
});

test("recurring days: same day of the month, 1, 3 or 12 months on; never after the 28th", () => {
  assert.equal(nextRecurringDate("2026-11-25", "MONTHLY", 25), "2026-12-25");
  assert.equal(nextRecurringDate("2026-12-25", "MONTHLY", 25), "2027-01-25", "across the year end");
  assert.equal(nextRecurringDate("2026-12-01", "QUARTERLY", 1), "2027-03-01");
  assert.equal(nextRecurringDate("2026-12-15", "YEARLY", 15), "2027-12-15");
  assert.equal(nextRecurringDate("2026-01-28", "MONTHLY", 31), "2026-02-28");
  assert.equal(firstRecurringDate("2026-11-10", 25), "2026-11-25");
  assert.equal(firstRecurringDate("2026-11-26", 25), "2026-12-25");
  assert.equal(firstRecurringDate("2026-11-25", 25), "2026-11-25", "the start day itself counts");
});

test("wiring", async () => {
  const read = (rel) => readFile(new URL("../" + rel, import.meta.url), "utf8");
  const pu = await read("src/routes.purchase.js");
  assert.match(pu, /route\("post", "\/admin\/purchase\/requests\/:id\/credit-note"/);
  assert.match(pu, /The credit notes cover the whole invoice: there is nothing to pay\./);
  assert.match(pu, /\(o\.invoice_amount - o\.credit_total\)::numeric as amount/, "the bank match looks for what was paid");
  assert.match(await read("src/routes.payments.js"), /sum\(invoice_amount - coalesce\(credit_total, 0\)\)/, "the balance sheet owes what is left");
  assert.match(await read("src/routes.finance-close.js"), /r\.post\("\/admin\/finance\/recurring-expenses"/);
  assert.match(await read("src/index.js"), /await runRecurringExpenses\(\)/);
  assert.match(await read("public/admin/beta-app.js"), /window\.ChurpayRecurringExpenses\.render\(recurring/);
  assert.match(await read("public/admin/beta-purchase.js"), /data-pu-credit/);
});

const DB_URL = process.env.FINANCE_CLOSE_DB_URL || "postgresql://localhost:5432/churpay_test";
test("the morning job creates pending expenses on their day, skips closed books, stops at the end", async (t) => {
  const client = new pg.Client({ connectionString: DB_URL, connectionTimeoutMillis: 1500 });
  try { await client.connect(); } catch { t.skip("local test database not reachable"); return; }
  if (!(await client.query("select to_regclass('church_recurring_expenses') is not null as ok")).rows[0].ok) { await client.end(); t.skip("migration not applied"); return; }
  const db = {
    any: (q, p) => client.query(q, p).then((r) => r.rows),
    none: (q, p) => client.query(q, p).then(() => undefined),
    one: (q, p) => client.query(q, p).then((r) => r.rows[0]),
    tx: async (fn) => { await client.query("savepoint rx"); try { const v = await fn(db); await client.query("release savepoint rx"); return v; } catch (e) { await client.query("rollback to savepoint rx"); throw e; } },
  };
  try {
    await client.query("begin");
    await client.query("update church_recurring_expenses set active = false");
    const church = (await client.query("select id from churches limit 1")).rows[0].id;
    await client.query("delete from church_finance_period_locks where church_id = $1", [church]);
    const tpl = (await client.query(
      `insert into church_recurring_expenses (church_id, payee, category, amount, frequency, day_of_month, next_date, ends_on) values ($1,'Landlord','Rent',8500,'MONTHLY',1,'2026-09-01','2026-11-30') returning id`, [church])).rows[0].id;
    await client.query("insert into church_finance_period_locks (church_id, locked_until) values ($1, '2026-09-30')", [church]);
    const { runRecurringExpenses } = await import("../src/recurring-expenses.js");
    const r = await runRecurringExpenses({ db, today: "2026-11-10" });
    assert.equal(r.created, 2, "October and November");
    assert.equal(r.skipped, 1, "September is in closed books");
    const made = (await client.query("select expense_date::text as d, status, source from church_expenses where recurring_id=$1 order by expense_date", [tpl])).rows;
    assert.deepEqual(made.map((m) => m.d), ["2026-10-01", "2026-11-01"]);
    assert.ok(made.every((m) => m.status === "PENDING" && m.source === "RECURRING"), "pending, for approval");
    const after = (await client.query("select next_date::text as n, active, last_error from church_recurring_expenses where id=$1", [tpl])).rows[0];
    assert.equal(after.n, "2026-12-01");
    assert.equal(after.active, false, "it ended on 30 November");
    const again = await runRecurringExpenses({ db, today: "2026-11-11" });
    assert.equal(again.created, 0, "nothing twice");
  } finally {
    await client.query("rollback").catch(() => {});
    await client.end();
  }
});
