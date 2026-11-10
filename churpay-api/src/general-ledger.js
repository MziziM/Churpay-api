// The church's own chart of accounts and manual journals (finance gaps step 6a, founder 2026-11-10). Gifts, expenses,
// payouts and refunds post themselves from their records in the accounting workbook; this file maps those postings onto
// the church's own accounts and checks a manual journal before it is posted. Pure where it can be, so tests read it.

/** The accounts every church starts with. The first eight are the workbook's own postings. */
export const DEFAULT_CHART = Object.freeze([
  { churpayCode: "1000", code: "1000", name: "Church bank account", type: "ASSET" },
  { churpayCode: "1100", code: "1100", name: "Paystack clearing", type: "ASSET" },
  { churpayCode: "1500", code: "1500", name: "Equipment and buildings", type: "ASSET" },
  { churpayCode: "2000", code: "2000", name: "Amounts owed", type: "LIABILITY" },
  { churpayCode: "3000", code: "3000", name: "Accumulated funds", type: "EQUITY" },
  { churpayCode: "4000", code: "4000", name: "Giving income", type: "INCOME" },
  { churpayCode: "4100", code: "4100", name: "Other income", type: "INCOME" },
  { churpayCode: "4200", code: "4200", name: "Giving refunds and reversals", type: "INCOME" },
  { churpayCode: "5000", code: "5000", name: "Church expenses", type: "EXPENSE" },
  { churpayCode: "6100", code: "6100", name: "Payment provider fees", type: "EXPENSE" },
  { churpayCode: "9999", code: "9999", name: "Suspense / fee variance", type: "EQUITY" },
]);

/** Bank and Paystack move only with real money (gifts, payouts, expenses), never by a typed journal. */
export const JOURNAL_BLOCKED_CHURPAY_CODES = Object.freeze(["1000", "1100"]);

export const ACCOUNT_TYPE_LABEL = Object.freeze({ ASSET: "Asset", LIABILITY: "Liability", EQUITY: "Fund balance", INCOME: "Income", EXPENSE: "Expense" });

const cents = (n) => Math.round((Number(n) || 0) * 100);

/**
 * A journal's lines → { ok, error, debit, credit }. Two lines or more, each a debit or a credit, balanced to the cent,
 * on the church's own active accounts, never on the bank or Paystack accounts.
 */
export function checkJournal(lines = [], accountsById = {}) {
  if (!Array.isArray(lines) || lines.length < 2) return { ok: false, error: "A journal needs at least two lines." };
  if (lines.length > 50) return { ok: false, error: "A journal can have up to 50 lines." };
  let debit = 0, credit = 0;
  for (const [i, line] of lines.entries()) {
    const acct = accountsById[line.accountId];
    if (!acct) return { ok: false, error: `Line ${i + 1}: choose one of the church's accounts.` };
    if (acct.active === false) return { ok: false, error: `Line ${i + 1}: ${acct.code} ${acct.name} is switched off.` };
    if (JOURNAL_BLOCKED_CHURPAY_CODES.includes(String(acct.churpay_code || acct.churpayCode || ""))) {
      return { ok: false, error: `Line ${i + 1}: ${acct.name} moves only with real money (gifts, payouts, expenses). Record the money instead of a journal.` };
    }
    const d = cents(line.debit), c = cents(line.credit);
    if (d < 0 || c < 0) return { ok: false, error: `Line ${i + 1}: amounts cannot be negative.` };
    if ((d > 0) === (c > 0)) return { ok: false, error: `Line ${i + 1}: give a debit or a credit, not both.` };
    debit += d; credit += c;
  }
  if (debit !== credit) return { ok: false, error: `The debits (R ${(debit / 100).toFixed(2)}) and credits (R ${(credit / 100).toFixed(2)}) must be equal.` };
  return { ok: true, debit: debit / 100, credit: credit / 100 };
}

/** "Expenses - Electricity" → "Electricity". */
export function categoryFromLedgerName(accountName = "") {
  const m = /^(?:Expenses|Other income) - (.+)$/.exec(String(accountName));
  return m ? m[1].trim() : null;
}

/**
 * The workbook's postings (Churpay codes) → the church's own accounts: an expense or other-income category that has an
 * account goes there; every other line goes to the church's account for that Churpay code (its own code and name).
 */
export function mapLedgerLines(lines = [], { byChurpay = {}, expense = {}, income = {} } = {}) {
  return lines.map((line) => {
    if (line.sourceType === "JOURNAL") return line;
    line = { ...line, churpayCode: line.churpayCode || line.accountCode }; // the plain export keeps Churpay's own code
    const cat = categoryFromLedgerName(line.accountName);
    const byCat = cat ? (line.accountCode === "5000" ? expense : line.accountCode === "4100" ? income : {})[cat.toLowerCase()] : null;
    if (byCat) return { ...line, accountCode: byCat.code, accountName: byCat.name, accountType: ACCOUNT_TYPE_LABEL[byCat.type] || line.accountType };
    const acct = byChurpay[line.accountCode];
    if (!acct) return line;
    const keepsDetail = cat && (line.accountCode === "5000" || line.accountCode === "4100");
    return { ...line, accountCode: acct.code, accountName: keepsDetail ? `${acct.name} - ${cat}` : line.accountCode === "4000" && /^Giving income - /.test(line.accountName) ? line.accountName.replace(/^Giving income/, acct.name) : acct.name };
  });
}

export async function ensureChart(db, churchId) {
  for (const a of DEFAULT_CHART) {
    await db.none(
      `insert into church_gl_accounts (church_id, code, name, type, churpay_code) values ($1,$2,$3,$4,$5)
       on conflict do nothing`,
      [churchId, a.code, a.name, a.type, a.churpayCode]
    );
  }
}

/** The church's chart, read once for the workbook: by Churpay code, and by expense and income category. */
export async function loadChartMaps(db, churchId) {
  const accounts = await db.manyOrNone("select id, code, name, type, churpay_code, active from church_gl_accounts where church_id=$1", [churchId]);
  const cats = await db.manyOrNone(
    `select c.kind, lower(c.category) as category, a.code, a.name, a.type from church_gl_category_accounts c join church_gl_accounts a on a.id = c.account_id where c.church_id=$1`,
    [churchId]
  );
  const byChurpay = {}, expense = {}, income = {};
  for (const a of accounts) if (a.churpay_code) byChurpay[a.churpay_code] = { code: a.code, name: a.name, type: a.type };
  for (const c of cats) (c.kind === "EXPENSE" ? expense : income)[c.category] = { code: c.code, name: c.name, type: c.type };
  return { accounts, byChurpay, expense, income };
}
