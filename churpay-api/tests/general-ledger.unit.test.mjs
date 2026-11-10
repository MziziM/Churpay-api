// The church's own chart of accounts and manual journals (finance gaps step 6a, founder 2026-11-10).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { checkJournal, mapLedgerLines, categoryFromLedgerName, DEFAULT_CHART, JOURNAL_BLOCKED_CHURPAY_CODES } from "../src/general-ledger.js";

const accts = {
  a: { code: "5100", name: "Audit fee", type: "EXPENSE", active: true },
  b: { code: "2100", name: "Accrued expenses", type: "LIABILITY", active: true },
  bank: { code: "1000", name: "Church bank account", type: "ASSET", churpay_code: "1000", active: true },
  off: { code: "5900", name: "Old", type: "EXPENSE", active: false },
};

test("a journal balances, uses one side per line, and never touches bank or Paystack", () => {
  assert.deepEqual(checkJournal([{ accountId: "a", debit: 4500 }, { accountId: "b", credit: "4500" }], accts), { ok: true, debit: 4500, credit: 4500 });
  assert.match(checkJournal([{ accountId: "a", debit: 100 }], accts).error, /at least two lines/);
  assert.match(checkJournal([{ accountId: "a", debit: 100 }, { accountId: "b", credit: 99.99 }], accts).error, /must be equal/);
  assert.match(checkJournal([{ accountId: "a", debit: 100, credit: 100 }, { accountId: "b", credit: 0 }], accts).error, /debit or a credit, not both/);
  assert.match(checkJournal([{ accountId: "bank", debit: 100 }, { accountId: "b", credit: 100 }], accts).error, /moves only with real money/);
  assert.match(checkJournal([{ accountId: "off", debit: 100 }, { accountId: "b", credit: 100 }], accts).error, /switched off/);
  assert.match(checkJournal([{ accountId: "zz", debit: 100 }, { accountId: "b", credit: 100 }], accts).error, /choose one of the church's accounts/);
  assert.deepEqual(JOURNAL_BLOCKED_CHURPAY_CODES, ["1000", "1100"]);
  assert.equal(DEFAULT_CHART.length, 11);
});

test("postings land on the church's own accounts", () => {
  assert.equal(categoryFromLedgerName("Expenses - Electricity"), "Electricity");
  assert.equal(categoryFromLedgerName("Church bank account"), null);
  const lines = [
    { sourceType: "EXPENSE", accountCode: "5000", accountName: "Expenses - Electricity", accountType: "Expense", debit: 900 },
    { sourceType: "EXPENSE", accountCode: "5000", accountName: "Expenses - Cleaning", accountType: "Expense", debit: 300 },
    { sourceType: "EXPENSE", accountCode: "1000", accountName: "Church bank account", accountType: "Asset", credit: 1200 },
    { sourceType: "GIVING", accountCode: "4000", accountName: "Giving income - Tithe", accountType: "Income", credit: 500 },
    { sourceType: "JOURNAL", accountCode: "5100", accountName: "Audit fee", accountType: "Expense", debit: 10 },
  ];
  const out = mapLedgerLines(lines, {
    byChurpay: { "1000": { code: "8400", name: "FNB cheque", type: "ASSET" }, "5000": { code: "6000", name: "General expenses", type: "EXPENSE" }, "4000": { code: "3500", name: "Tithes and offerings", type: "INCOME" } },
    expense: { electricity: { code: "6100E", name: "Electricity and water", type: "EXPENSE" } },
  });
  assert.deepEqual([out[0].accountCode, out[0].accountName], ["6100E", "Electricity and water"], "a category with its own account");
  assert.deepEqual([out[1].accountCode, out[1].accountName], ["6000", "General expenses - Cleaning"], "the rest stay on the main account, by name");
  assert.deepEqual([out[2].accountCode, out[2].accountName], ["8400", "FNB cheque"]);
  assert.deepEqual([out[3].accountCode, out[3].accountName], ["3500", "Tithes and offerings - Tithe"]);
  assert.equal(out[4], lines[4], "journal lines are already on the church's accounts");
  assert.equal(out[0].churpayCode, "5000", "the plain export keeps Churpay's own code");
});

test("wiring: routes, workbook, portal, and journals that cannot be edited", async () => {
  const read = (rel) => readFile(new URL("../" + rel, import.meta.url), "utf8");
  const router = await read("src/routes.finance-close.js");
  for (const path of ["/admin/finance/ledger", "/admin/finance/ledger/accounts", "/admin/finance/ledger/categories", "/admin/finance/ledger/journals", "/admin/finance/ledger/journals/:id/reverse"]) assert.ok(router.includes(`"${path}"`), path);
  const payments = await read("src/routes.payments.js");
  assert.match(payments, /ledgerLines\.splice\(0, ledgerLines\.length, \.\.\.mapLedgerLines\(ledgerLines, chartMaps\)\)/);
  assert.match(payments, /sourceType: "JOURNAL"/);
  assert.match(payments, /const journalAssets = /);
  const sql = await read("migrations/20261110_2300__general_ledger.sql");
  assert.match(sql, /A posted journal cannot be changed or removed\. Reverse it with a new journal\./);
  assert.match(sql, /trg_church_gl_journals_period_lock/);
  const html = await read("public/admin/beta.html");
  assert.match(html, /data-section="ledger"/);
  assert.match(html, /\/admin\/beta-ledger\.js/);
  const app = await read("public/admin/beta-app.js");
  assert.match(app, /'purchase','ledger'[^\]]*\]\.indexOf\(sectionKey\)/, "the Ledger pill is a Growth and Church+ page");
});
