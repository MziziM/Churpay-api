// Finance gaps step 1 (founder 2026-11-10: "we can add them all", step by step): close the books up to a day, and the
// journal for the accountant. 1. The journal file and the closed-books answer (always run). 2. The database guard on a
// throwaway transaction in the local test database (skipped, and says so, when it is not reachable).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { journalCsv, periodLockAnswers, notePeriodLockError, periodLockMessage, CHURPAY_ACCOUNTS } from "../src/finance-close.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const read = (rel) => fs.readFileSync(path.resolve(here, "..", rel), "utf8");

const lines = [
  { journalId: "GIVING-1", entryDate: "2026-10-05", sourceType: "GIVING", reference: "TX1", accountCode: "1100", accountName: "Paystack clearing", debit: 97, credit: 0, memo: "Thandi", fundName: "Tithe" },
  { journalId: "GIVING-1", entryDate: "2026-10-05", sourceType: "GIVING", reference: "TX1", accountCode: "6100", accountName: "Payment provider fees", debit: 3, credit: 0, memo: "Thandi", fundName: "Tithe" },
  { journalId: "GIVING-1", entryDate: "2026-10-05", sourceType: "GIVING", reference: "TX1", accountCode: "4000", accountName: "Giving income - Tithe", debit: 0, credit: 100, memo: "=cmd", fundName: "Tithe" },
];

test("the Xero journal: dd/mm/yyyy, debit positive, credit negative, the church's own codes", () => {
  const { csv, filename } = journalCsv(lines, { target: "xero", codes: { "4000": { code: "200", name: "Tithes" } }, from: "2026-10-01", to: "2026-10-31" });
  assert.equal(filename, "journal-xero-2026-10-01-to-2026-10-31.csv");
  const rows = csv.replace(/^﻿/, "").trim().split("\r\n");
  assert.equal(rows[0], "*Narration,*Date,Description,*AccountCode,*TaxRate,*Amount,TrackingName1,TrackingOption1");
  assert.match(rows[1], /^GIVING-1 TX1,05\/10\/2026,.*,1100,No VAT,97\.00,Fund,Tithe$/);
  assert.match(rows[3], /,200,No VAT,-100\.00,/, "income is a credit, with the accountant's code");
  const total = rows.slice(1).reduce((sum, row) => sum + Number(row.split(",")[5]), 0);
  assert.equal(Math.round(total * 100), 0, "a journal balances");
});

test("the Sage/Pastel and plain journals keep debits and credits apart", () => {
  const sage = journalCsv(lines, { target: "sage" }).csv.trim().split("\r\n");
  assert.equal(sage[0].replace(/^﻿/, ""), "Date,Reference,Account,Account name,Description,Debit,Credit");
  assert.match(sage[3], /,4000,Giving income - Tithe,.*,,100\.00$/);
  const plain = journalCsv(lines, { target: "plain" }).csv;
  assert.match(plain, /Churpay code/);
  assert.doesNotMatch(plain, /,=cmd/, "a cell that starts with = is not run as a formula");
  assert.equal(CHURPAY_ACCOUNTS.length, 8);
});

test("a change to closed books answers 409 with the reason, not a 500", async () => {
  const sent = {};
  const res = { statusCode: 200, status(code) { this.statusCode = code; return this; }, json(body) { sent.body = body; sent.status = this.statusCode; return this; } };
  await new Promise((resolve) => periodLockAnswers({}, res, () => {
    notePeriodLockError({ code: "CPL01", message: "[period-locked] The books are closed up to 31 Oct 2026. Open them again under Finance › Reports › Close and export before changing anything dated on or before that day." });
    res.status(500).json({ error: "Internal server error" });
    resolve();
  }));
  assert.equal(sent.status, 409);
  assert.equal(sent.body.code, "PERIOD_LOCKED");
  assert.match(sent.body.error, /^The books are closed up to 31 Oct 2026\./);
  assert.equal(periodLockMessage({ message: "[period-locked] x" }), "x");
  const other = { statusCode: 200, status(code) { this.statusCode = code; return this; }, json(body) { this.body = body; return this; } };
  periodLockAnswers({}, other, () => other.status(500).json({ error: "Internal server error" }));
  assert.equal(other.statusCode, 500, "other errors are left alone");
});

test("wiring: db notes the refusal, the app answers it, alerts skip it, the portal opens it", () => {
  assert.match(read("src/db.js"), /notePeriodLockError\(err\);[\s\S]*notePeriodLockError\(err\);/, "both pool and transaction queries");
  assert.match(read("src/index.js"), /app\.use\(periodLockAnswers\)/);
  assert.match(read("src/error-tracking.js"), /\[period-locked\]/);
  assert.match(read("src/routes.payments.js"), /router\.use\(createFinanceCloseRouter\(\{ db, requireStaff \}\)\)/);
  assert.match(read("src/routes.payments.js"), /const isJournalExport = exportFormat === "journal";/);
  assert.match(read("public/admin/beta-app.js"), /window\.betaFinanceClose\.open\(financeReportQuery\(\)\)/);
  assert.match(read("public/admin/beta.html"), /\/admin\/beta-close\.js/);
  const router = read("src/routes.finance-close.js");
  assert.match(router, /Only the church admin can open closed books again\./);
  assert.match(router, /Say why the books are being opened again\./);
});

const DB_URL = process.env.FINANCE_CLOSE_DB_URL || "postgresql://localhost:5432/churpay_test";
async function connect() {
  const client = new pg.Client({ connectionString: DB_URL, connectionTimeoutMillis: 1500 });
  try {
    await client.connect();
    const ok = await client.query("select to_regclass('church_finance_period_locks') is not null as ok");
    if (!ok.rows[0].ok) { await client.end(); return null; }
    return client;
  } catch {
    return null;
  }
}

test("the database refuses changes to closed books", async (t) => {
  const client = await connect();
  if (!client) { t.skip("local test database not reachable (or migration not applied)"); return; }
  const refused = async (sql, params) => {
    await client.query("savepoint s");
    try { await client.query(sql, params); await client.query("release savepoint s"); return false; }
    catch (err) { await client.query("rollback to savepoint s"); if (err.code !== "CPL01") throw err; return true; }
  };
  try {
    await client.query("begin");
    const church = (await client.query("select id from churches limit 1")).rows[0].id;
    await client.query("delete from church_finance_period_locks where church_id = $1", [church]); // start from open books (rolled back after)
    const exp = (await client.query("insert into church_expenses (church_id, amount, category, expense_date) values ($1, 500, 'Electricity', '2026-10-20') returning id", [church])).rows[0].id;
    const inc = (await client.query("insert into church_income (church_id, amount, category, income_date) values ($1, 900, 'Hall hire', '2026-10-21') returning id", [church])).rows[0].id;
    await client.query("insert into church_finance_period_locks (church_id, locked_until) values ($1, '2026-10-31') on conflict (church_id) do update set locked_until='2026-10-31'", [church]);

    assert.equal(await refused("insert into church_expenses (church_id, amount, expense_date) values ($1, 50, '2026-10-31')", [church]), true, "no new expense on the closing day");
    assert.equal(await refused("insert into church_expenses (church_id, amount, expense_date) values ($1, 50, '2026-11-01')", [church]), false, "the next day is open");
    assert.equal(await refused("update church_expenses set amount = 600 where id = $1", [exp]), true, "the amount cannot change");
    assert.equal(await refused("update church_expenses set expense_date = '2026-11-02' where id = $1", [exp]), true, "it cannot be moved out of the closed month");
    assert.equal(await refused("update church_expenses set status = 'VOIDED' where id = $1", [exp]), true, "it cannot be voided");
    assert.equal(await refused("update church_expenses set notes = 'checked', updated_at = now() where id = $1", [exp]), false, "a note can still be added");
    assert.equal(await refused("update church_expenses set reconciliation_status = 'CLEARED' where id = $1", [exp]), false, "matching to the bank still works");
    assert.equal(await refused("delete from church_expenses where id = $1", [exp]), true, "it cannot be removed");
    assert.equal(await refused("update church_income set amount = 1 where id = $1", [inc]), true, "other income is closed too");

    const draft = (await client.query("insert into church_payroll_runs (church_id, period_start, period_end, pay_date) values ($1, '2026-10-01', '2026-10-31', '2026-10-25') returning id", [church])).rows[0].id;
    assert.equal(await refused("update church_payroll_runs set notes = 'draft work' where id = $1", [draft]), false, "a draft pay run is not on the books yet");
    assert.equal(await refused("update church_payroll_runs set status = 'APPROVED' where id = $1", [draft]), true, "it cannot be approved into a closed month");

    await client.query("delete from church_finance_period_locks where church_id = $1", [church]);
    assert.equal(await refused("update church_expenses set amount = 600 where id = $1", [exp]), false, "open books can change again");
  } finally {
    await client.query("rollback").catch(() => {});
    await client.end();
  }
});

// ---- Step 2: restricted funds, a fund on an expense, money moved between funds, the balance sheet ----
test("step 2 wiring: restricted funds, expense fund, moves, balance sheet", () => {
  const payments = read("src/routes.payments.js");
  assert.match(payments, /General Offering and Tithe are for the church's everyday work, so they cannot be restricted\./);
  assert.match(payments, /coalesce\(e\.fund_id, sir\.fund_id\) as fund_id/, "fund balances count an expense's own fund");
  assert.match(payments, /moves as \(/, "fund balances count money moved between funds");
  assert.match(payments, /balanceSheet = \{/);
  assert.match(payments, /of restricted money has been used for everyday costs/);
  const router = read("src/routes.finance-close.js");
  assert.match(router, /is restricted\. Only the church admin can move money out of it\./);
  assert.match(router, /r\.put\("\/admin\/expenses\/:expenseId\/fund"/);
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /title:'Balance sheet'/);
  assert.match(portal, /actions:\['createFund','moveFunds','generateQr'\]/);
  assert.match(portal, /\{label:'Paid from fund', name:'fundId', type:'select', options:expenseFundOptions\}/);
});

test("the database keeps moves between funds honest", async (t) => {
  const client = await connect();
  if (!client) { t.skip("local test database not reachable (or migration not applied)"); return; }
  const refused = async (sql, params) => {
    await client.query("savepoint s");
    try { await client.query(sql, params); await client.query("release savepoint s"); return null; }
    catch (err) { await client.query("rollback to savepoint s"); return err.code; }
  };
  try {
    await client.query("begin");
    const church = (await client.query("select id from churches limit 1")).rows[0].id;
    await client.query("delete from church_finance_period_locks where church_id = $1", [church]);
    const funds = (await client.query("select id from funds where church_id = $1 order by name limit 2", [church])).rows;
    assert.equal(funds.length, 2, "the test church has two funds");
    assert.equal(await refused("insert into church_fund_transfers (church_id, from_fund_id, to_fund_id, amount, reason) values ($1,$2,$2,10,'x')", [church, funds[0].id]), "23514", "not into the same fund");
    assert.equal(await refused("insert into church_fund_transfers (church_id, from_fund_id, to_fund_id, amount, reason) values ($1,$2,$3,0,'x')", [church, funds[0].id, funds[1].id]), "23514", "not a zero amount");
    assert.equal(await refused("insert into church_fund_transfers (church_id, from_fund_id, to_fund_id, amount, reason, transfer_date) values ($1,$2,$3,10,'roof','2026-10-10')", [church, funds[0].id, funds[1].id]), null);
    await client.query("insert into church_finance_period_locks (church_id, locked_until) values ($1, '2026-10-31')", [church]);
    assert.equal(await refused("insert into church_fund_transfers (church_id, from_fund_id, to_fund_id, amount, reason, transfer_date) values ($1,$2,$3,10,'late','2026-10-30')", [church, funds[0].id, funds[1].id]), "CPL01", "closed books cover moves");
    assert.equal(await refused("update church_fund_transfers set status = 'VOIDED' where church_id = $1 and reason = 'roof'", [church]), "CPL01", "a move in a closed month cannot be cancelled");
    const exp = (await client.query("insert into church_expenses (church_id, amount, category, expense_date) values ($1, 80, 'Roof', '2026-11-03') returning id", [church])).rows[0].id;
    assert.equal(await refused("update church_expenses set fund_id = $2 where id = $1", [exp, funds[0].id]), null, "an open-month expense can get a fund");
  } finally {
    await client.query("rollback").catch(() => {});
    await client.end();
  }
});
