// Finance › Books (founder 2026-11-18: "what sage has does owner finances has and will investors and account be able
// to read the whole finances" → "Yes, build it"): the same money Finance already shows, written as an accountant reads
// it: a ledger with account codes, a trial balance and a balance sheet. Nothing new is recorded here and nothing is
// changed: every figure comes from Finance's own months (createMoney), so the profit in the books is the profit on
// Profit and loss, and the bank in the books is the cash on Overview.
//
// The books start at the first month-end bank balance. Money counts when it moves (what Finance has always done), so
// invoices not yet paid and equipment are not on the balance sheet; the accountant adds those at year end.
// The pieces here are plain functions so they can be tested without a database.

const pad = (n) => String(n).padStart(2, "0");
const monthOf = (d) => String(d instanceof Date ? d.toISOString() : d).slice(0, 7);
const dayOf = (d) => String(d instanceof Date ? d.toISOString() : d).slice(0, 10);
const lastDay = (ym) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)), 0)).getUTCDate();
export const monthEnd = (ym) => `${ym}-${pad(lastDay(ym))}`;
export const addMonths = (ym, n) => { const d = new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + n, 1)); return d.toISOString().slice(0, 7); };
/** every month from a to b, both included; none when b is before a */
export function monthsBetween(a, b) { const out = []; for (let m = a; m <= b && out.length < 240; m = addMonths(m, 1)) out.push(m); return out; }
const monthName = (ym) => new Date(`${ym}-01T12:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" });

/** the first month of the financial year that holds `month`; yearEnd is "MM-DD" (the company's year end), else December */
export function yearStart(month, yearEnd) {
  const m = /^(\d{2})-\d{2}$/.exec(String(yearEnd || ""));
  const first = m ? (Number(m[1]) % 12) + 1 : 1; // the month after the year end
  const y = Number(month.slice(0, 4)), mm = Number(month.slice(5, 7));
  return `${mm >= first ? y : y - 1}-${pad(first)}`;
}

const INCOME = [["FEES", "fees", "Giving fees"], ["SUBS", "subscriptions", "Subscriptions"], ["PACKS", "packs", "Message packs"], ["KIT", "kit", "Kit sales"]];
const FIXED_COSTS = [["TEAM", "team", "Team pay"], ["COMMISSION", "crmCommission", "Commission paid in the CRM"], ["KITSTOCK", "kitStock", "Church kit stock sold"], ["CARDFEES", "cardFees", "Paystack card fees (estimated)"]];

/**
 * The chart of accounts: Finance's own lines with a code each. `codes` holds the accountant's own codes by key.
 * type: asset, liability, equity, income or expense.
 */
export function bookAccounts(costCategories = {}, fundingCategories = {}, codes = {}) {
  const list = [
    ["BANK", "1000", "Bank", "asset"],
    ["SUSPENSE", "1900", "Bank differences not yet explained", "asset"],
    ["LOANS", "2000", "Loans", "liability"],
    ["F:LOAN", "2010", "Loans entered as money in", "liability"],
  ];
  Object.keys(fundingCategories).filter((k) => k !== "LOAN").forEach((k, i) => list.push([`F:${k}`, String(3000 + i * 10), fundingCategories[k], "equity"]));
  list.push(["RETAINED", "3800", "Profit or loss before this period", "equity"], ["OPENING", "3900", "Before the books started", "equity"]);
  INCOME.forEach(([key, , name], i) => list.push([key, String(4000 + i * 100), name, "income"]));
  FIXED_COSTS.forEach(([key, , name], i) => list.push([key, String(5000 + i * 10), name, "expense"]));
  Object.keys(costCategories).forEach((k, i) => list.push([`C:${k}`, String(5100 + i * 10), costCategories[k], "expense"]));
  return list.map(([key, code, name, type]) => ({ key, code: String(codes[key] || code), name, type }));
}

/**
 * The ledger: one balanced journal for everything Finance counted, from the opening balance to the last month given.
 *   rows       Finance's months after the opening month, in order (createMoney(...).money)
 *   entries    every finance entry (costs and money in), as Finance reads them
 *   opening    { date, bankCents, loansCents, funding: { CATEGORY: cents } } on the day the books start
 *   checks     month-end bank check-ins after the opening: { onDate, differenceCents } (bank minus what was recorded)
 *   counts     (entry, "YYYY-MM") → does this entry count in that month (Finance's own rule, repeats and all)
 * Each line: { journal, date, account, memo, debit, credit } in cents; every journal's debits equal its credits.
 */
export function buildLedger({ rows = [], entries = [], opening, checks = [], counts, costCategories = {}, today }) {
  const lines = []; let n = 0;
  const journal = (date, memo, pairs) => {
    const clean = pairs.filter(([, cents]) => Math.round(cents) !== 0); if (!clean.length) return;
    n += 1; const id = `J${String(n).padStart(4, "0")}`;
    for (const [account, cents] of clean) lines.push({ journal: id, date, account, memo, debit: cents > 0 ? Math.round(cents) : 0, credit: cents < 0 ? -Math.round(cents) : 0 });
  };
  // money into the bank: +bank, the other side negative (a credit); money out: the other side positive (a debit)
  const moneyIn = (date, memo, account, cents) => journal(date, memo, [["BANK", cents], [account, -cents]]);
  const moneyOut = (date, memo, account, cents) => journal(date, memo, [[account, cents], ["BANK", -cents]]);

  if (opening) {
    const funding = Object.entries(opening.funding || {});
    const equity = Number(opening.bankCents || 0) - Number(opening.loansCents || 0) - funding.reduce((t, [, c]) => t + Number(c), 0);
    journal(dayOf(opening.date), "Opening balances", [["BANK", Number(opening.bankCents || 0)], ["LOANS", -Number(opening.loansCents || 0)],
      ...funding.map(([k, c]) => [`F:${k}`, -Number(c)]), ["OPENING", -equity]]);
  }
  for (const r of rows) {
    const m = r.month; const label = monthName(m);
    const end = today && monthOf(today) === m ? dayOf(today) : monthEnd(m);
    const dateIn = (e) => (monthOf(e.spentOn) === m ? dayOf(e.spentOn) : `${m}-${pad(Math.min(lastDay(m), Number(dayOf(e.spentOn).slice(8, 10)) || 1))}`);
    for (const [key, field, name] of INCOME) moneyIn(end, `${name}, ${label}`, key, Number(r.income?.[field] || 0));
    for (const [key, field, name] of FIXED_COSTS) moneyOut(end, `${name}, ${label}`, key, Number(r.costs?.[field] || 0));
    const mine = entries.filter((e) => counts(e, m));
    for (const [cat, total] of Object.entries(r.costs?.byCategory || {})) {
      let listed = 0;
      for (const e of mine) { if (e.kind === "FUNDING" || e.category !== cat) continue; listed += Number(e.amountCents); moneyOut(dateIn(e), e.description, `C:${cat}`, Number(e.amountCents)); }
      // what Finance counted in this kind beyond the entries: approved staff claims, loan interest, a purchase a lender paid for
      moneyOut(end, `${cat === "LOAN_INTEREST" ? "Loan interest" : `Other ${String(costCategories[cat] || cat).toLowerCase()}`}, ${label}`, `C:${cat}`, Number(total) - listed);
    }
    let fundingListed = 0;
    for (const e of mine) { if (e.kind !== "FUNDING") continue; fundingListed += Number(e.amountCents); moneyIn(dateIn(e), e.description, `F:${e.category}`, Number(e.amountCents)); }
    moneyIn(end, `Loan received, ${label}`, "LOANS", Number(r.funding || 0) - fundingListed);
    moneyOut(end, `Loan capital repaid, ${label}`, "LOANS", Number(r.loanRepaid || 0));
  }
  // the bank said something else at a month end: the difference waits in its own account until it is explained
  for (const c of checks) moneyIn(dayOf(c.onDate), `Bank difference at ${dayOf(c.onDate)}`, "SUSPENSE", Number(c.differenceCents || 0));
  return lines.sort((a, b) => a.date.localeCompare(b.date) || a.journal.localeCompare(b.journal));
}

/**
 * The trial balance for a period that starts in `fromMonth`: what is owned, owed and put in is up to date; income and
 * costs are the period's own, and everything earned or lost before it is one line. Debits always equal credits.
 */
export function trialBalance(lines, accounts, fromMonth) {
  const byKey = new Map(accounts.map((a) => [a.key, a]));
  const net = new Map(); let earlier = 0;
  for (const l of lines) {
    const a = byKey.get(l.account) || { key: l.account, code: "5990", name: l.account.replace(/^[CF]:/, ""), type: l.account.startsWith("F:") ? "equity" : "expense" };
    if (!byKey.has(a.key)) byKey.set(a.key, a);
    const v = l.debit - l.credit;
    if ((a.type === "income" || a.type === "expense") && fromMonth && monthOf(l.date) < fromMonth) { earlier += v; continue; }
    net.set(a.key, (net.get(a.key) || 0) + v);
  }
  if (earlier) net.set("RETAINED", (net.get("RETAINED") || 0) + earlier);
  const rows = [...net.entries()].filter(([, v]) => v !== 0).map(([key, v]) => ({ ...byKey.get(key), debit: v > 0 ? v : 0, credit: v < 0 ? -v : 0 }))
    .sort((a, b) => String(a.code).localeCompare(String(b.code), "en", { numeric: true }) || a.name.localeCompare(b.name));
  return { rows, debit: rows.reduce((t, r) => t + r.debit, 0), credit: rows.reduce((t, r) => t + r.credit, 0) };
}

/** The balance sheet and the period's profit and loss, from the trial balance. own − owe always equals left. */
export function statements(trial) {
  const of = (type, sign) => trial.rows.filter((r) => r.type === type).map((r) => ({ key: r.key, code: r.code, name: r.name, cents: sign * (r.debit - r.credit) }));
  const sum = (list) => list.reduce((t, r) => t + r.cents, 0);
  const income = of("income", -1), costs = of("expense", 1);
  const profit = sum(income) - sum(costs);
  const own = of("asset", 1), owe = of("liability", -1);
  const left = [...of("equity", -1), { key: "PROFIT", code: "", name: profit < 0 ? "Loss this period" : "Profit this period", cents: profit }].filter((r) => r.cents !== 0);
  return { own, owe, left, ownCents: sum(own), oweCents: sum(owe), leftCents: sum(left), income, costs, incomeCents: sum(income), costsCents: sum(costs), profitCents: profit };
}

/** ledger lines as the church portal's journal export reads them (finance-close.js journalCsv): rands, not cents */
export function ledgerForExport(lines, accounts) {
  const byKey = new Map(accounts.map((a) => [a.key, a]));
  return lines.map((l) => { const a = byKey.get(l.account) || { code: "5990", name: l.account };
    return { journalId: l.journal, reference: "", entryDate: l.date, accountCode: a.code, accountName: a.name, churpayCode: l.account, memo: l.memo, debit: l.debit / 100, credit: l.credit / 100 }; });
}
