// Closing the books (finance gaps step 1, founder 2026-11-10). The database itself refuses any change to an expense,
// other income or an approved pay run dated on or before the church's closing date (triggers in
// migrations/20261110_1000__finance_period_lock.sql, SQLSTATE CPL01). Many routes answer any database error with a 500,
// so this file remembers a closed-period refusal for the request and turns that 500 into a clear 409 instead.
import { AsyncLocalStorage } from "node:async_hooks";

export const PERIOD_LOCK_SQLSTATE = "CPL01";
const store = new AsyncLocalStorage();

/** Called by src/db.js on every failed query: keeps the refusal so the answer can say why. */
export function notePeriodLockError(err) {
  if (err?.code !== PERIOD_LOCK_SQLSTATE) return;
  const ctx = store.getStore();
  if (ctx) ctx.error = err;
}

export function isPeriodLockError(err) {
  return err?.code === PERIOD_LOCK_SQLSTATE;
}

export function periodLockMessage(err) {
  return String(err?.message || "The books are closed for that date.").replace(/^\[period-locked\]\s*/, "");
}

/** Express middleware: a 5xx answer after a closed-period refusal goes out as 409 with the reason. */
export function periodLockAnswers(req, res, next) {
  const ctx = {};
  const json = res.json.bind(res);
  res.json = (body) => {
    if (ctx.error && res.statusCode >= 500) {
      res.status(409);
      return json({ error: periodLockMessage(ctx.error), code: "PERIOD_LOCKED" });
    }
    return json(body);
  };
  store.run(ctx, next);
}

/** The accounts the journal export uses (the same codes as the accounting workbook). */
export const CHURPAY_ACCOUNTS = Object.freeze([
  { code: "1000", name: "Church bank account", type: "Asset" },
  { code: "1100", name: "Paystack clearing", type: "Asset" },
  { code: "4000", name: "Giving income", type: "Income" },
  { code: "4100", name: "Other income", type: "Income" },
  { code: "4200", name: "Giving refunds and reversals", type: "Contra income" },
  { code: "5000", name: "Church expenses", type: "Expense" },
  { code: "6100", name: "Payment provider fees", type: "Expense" },
  { code: "9999", name: "Suspense / fee variance", type: "Control" },
]);

export const JOURNAL_TARGETS = Object.freeze({
  xero: "Xero manual journal",
  sage: "Sage or Pastel journal",
  plain: "Journal (any accountant)",
});

const csvCell = (value) => {
  const raw = String(value ?? "");
  // a cell that starts with = + - @ would run as a formula in Excel; a plain amount such as -100.00 is left as it is
  const text = typeof value === "string" && /^[\s]*[=+\-@]/.test(raw) && !/^-?\d+(\.\d+)?$/.test(raw) ? `'${raw}` : raw;
  return /[",\n\r]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
};
const amount = (n) => (Math.round((Number(n) || 0) * 100) / 100).toFixed(2);
const dmy = (iso) => {
  const [y, m, d] = String(iso || "").slice(0, 10).split("-");
  return y && m && d ? `${d}/${m}/${y}` : "";
};

/**
 * Ledger lines from the accounting workbook → the journal file an accountant imports.
 * `codes` maps a Churpay account code to the accountant's own { code, name }.
 */
export function journalCsv(lines, { target = "plain", codes = {}, from = "", to = "" } = {}) {
  const mapCode = (line) => codes[line.accountCode]?.code || line.accountCode;
  const mapName = (line) => codes[line.accountCode]?.name || line.accountName;
  const describe = (line) => [line.sourceType, line.reference, line.memo, line.fundName].filter(Boolean).join(" · ").slice(0, 240);
  const rows = [];
  if (target === "xero") {
    // Xero › Accounting › Manual journals › Import: one narration per journal, debit positive and credit negative.
    rows.push(["*Narration", "*Date", "Description", "*AccountCode", "*TaxRate", "*Amount", "TrackingName1", "TrackingOption1"]);
    for (const line of lines) {
      const value = Number(line.debit || 0) - Number(line.credit || 0);
      rows.push([`${line.journalId} ${line.reference || ""}`.trim(), dmy(line.entryDate), describe(line), mapCode(line), "No VAT", amount(value), line.fundName ? "Fund" : "", line.fundName || ""]);
    }
  } else if (target === "sage") {
    rows.push(["Date", "Reference", "Account", "Account name", "Description", "Debit", "Credit"]);
    for (const line of lines) {
      rows.push([dmy(line.entryDate), String(line.reference || line.journalId).slice(0, 30), mapCode(line), mapName(line), describe(line), line.debit ? amount(line.debit) : "", line.credit ? amount(line.credit) : ""]);
    }
  } else {
    rows.push(["Date", "Journal", "Reference", "Account code", "Account", "Churpay code", "Description", "Fund", "Debit", "Credit"]);
    for (const line of lines) {
      rows.push([String(line.entryDate || "").slice(0, 10), line.journalId, line.reference || "", mapCode(line), mapName(line), line.churpayCode || line.accountCode, describe(line), line.fundName || "", amount(line.debit), amount(line.credit)]);
    }
  }
  const body = rows.map((row) => row.map(csvCell).join(",")).join("\r\n");
  return { csv: `﻿${body}\r\n`, filename: `journal-${target}-${from || "from"}-to-${to || "to"}.csv` };
}
