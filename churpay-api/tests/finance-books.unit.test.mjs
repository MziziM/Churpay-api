import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { bookAccounts, buildLedger, trialBalance, statements, ledgerForExport, monthsBetween, yearStart, monthEnd } = await import("../src/finance-books.js");
const { entryMonths, cashFlow, FINANCE_COST_CATEGORIES, FINANCE_FUNDING_CATEGORIES } = await import("../src/routes.super-finance.js");
const { journalCsv } = await import("../src/finance-close.js");

const row = (month, income, costs, more = {}) => {
  const i = { fees: 0, subscriptions: 0, packs: 0, kit: 0, ...income }; i.total = i.fees + i.subscriptions + i.packs + i.kit;
  const c = { team: 0, crmCommission: 0, kitStock: 0, cardFees: 0, byCategory: {}, ...costs };
  c.total = c.team + c.crmCommission + c.kitStock + c.cardFees + Object.values(c.byCategory).reduce((a, b) => a + b, 0);
  return { month, income: i, costs: c, profit: i.total - c.total, funding: 0, loanRepaid: 0, ...more };
};
const entry = (id, kind, category, description, spentOn, amountCents, more = {}) => ({ id, kind, category, description, spentOn, amountCents, recurring: false, ...more });
const counts = (e, m) => entryMonths(e, [m]).length > 0;

// books opened 31 Aug 2026 with R100 000 in the bank, a R20 000 loan still owed and R150 000 put in before
const entries = [
  entry("e0", "FUNDING", "OWNER", "Founder start-up money", "2026-06-01", 15000000),
  entry("e1", "COST", "TECH", "Google Workspace", "2026-06-01", 40000, { recurring: true }),
  entry("e2", "COST", "TRAVEL", "POS Purchase Uber", "2026-09-14", 30000),
  entry("e3", "FUNDING", "INVESTMENT", "Seed investment", "2026-10-05", 5000000),
];
const rows = [
  row("2026-09", { fees: 500000, subscriptions: 1000000 }, { team: 2000000, cardFees: 30000, byCategory: { TECH: 40000, TRAVEL: 30000 + 12000, LOAN_INTEREST: 5000 } }, { loanRepaid: 100000 }),
  row("2026-10", { subscriptions: 1500000, packs: 20000 }, { team: 2000000, byCategory: { TECH: 40000 } }, { funding: 5000000 + 3000000 }), // the investment and a new loan
];
const opening = { date: "2026-08-31", bankCents: 10000000, loansCents: 2000000, funding: { OWNER: 15000000 } };
const accounts = bookAccounts(FINANCE_COST_CATEGORIES, FINANCE_FUNDING_CATEGORIES);
const lines = buildLedger({ rows, entries, opening, checks: [{ onDate: "2026-09-30", differenceCents: -2500 }], counts, costCategories: FINANCE_COST_CATEGORIES });

test("Books: every journal balances, and the bank is the opening balance plus everything Finance counted (founder 2026-11-18)", () => {
  const byJournal = new Map();
  for (const l of lines) byJournal.set(l.journal, (byJournal.get(l.journal) || 0) + l.debit - l.credit);
  for (const [id, v] of byJournal) assert.equal(v, 0, `${id} balances`);
  const bank = lines.filter((l) => l.account === "BANK").reduce((t, l) => t + l.debit - l.credit, 0);
  assert.equal(bank, opening.bankCents + rows.reduce((t, r) => t + cashFlow(r), 0) - 2500);
  // a line for each cost entered, the rest of a kind as one line (here an approved claim of R120), and the bank difference on its own account
  assert.ok(lines.some((l) => l.account === "C:TRAVEL" && l.memo === "POS Purchase Uber" && l.debit === 30000 && l.date === "2026-09-14"));
  assert.ok(lines.some((l) => l.account === "C:TRAVEL" && /^Other travel/.test(l.memo) && l.debit === 12000));
  assert.ok(lines.some((l) => l.account === "C:LOAN_INTEREST" && /^Loan interest, September 2026$/.test(l.memo) && l.debit === 5000));
  assert.ok(lines.some((l) => l.account === "C:TECH" && l.date === "2026-10-01" && l.debit === 40000), "a repeating cost on its day each month");
  assert.ok(lines.some((l) => l.account === "SUSPENSE" && l.debit === 2500 && l.date === "2026-09-30"));
  assert.ok(lines.some((l) => l.account === "LOANS" && /^Loan received/.test(l.memo) && l.credit === 3000000));
  assert.ok(lines.some((l) => l.account === "F:INVESTMENT" && l.credit === 5000000 && l.date === "2026-10-05"));
});

test("Books: the trial balance agrees, the period's profit is Finance's profit, and what is owned less what is owed is what is left", () => {
  const all = trialBalance(lines, accounts, "2026-09");
  assert.equal(all.debit, all.credit);
  const s = statements(all);
  assert.equal(s.profitCents, rows.reduce((t, r) => t + r.profit, 0));
  assert.equal(s.ownCents - s.oweCents, s.leftCents);
  assert.equal(s.oweCents, 2000000 - 100000 + 3000000);
  assert.equal(s.own.find((r) => r.key === "BANK").cents, lines.filter((l) => l.account === "BANK").reduce((t, l) => t + l.debit - l.credit, 0));
  assert.deepEqual(s.left.map((r) => r.key).sort(), ["F:INVESTMENT", "F:OWNER", "OPENING", "PROFIT"]);
  // only October: September's loss is one line, the balance sheet is unchanged
  const oct = trialBalance(lines, accounts, "2026-10"); const so = statements(oct);
  assert.equal(oct.debit, oct.credit);
  assert.equal(so.profitCents, rows[1].profit);
  assert.equal(so.left.find((r) => r.key === "RETAINED").cents, rows[0].profit);
  assert.equal(so.ownCents, s.ownCents); assert.equal(so.oweCents, s.oweCents); assert.equal(so.leftCents, s.leftCents);
  // rows are in code order and carry the accountant's own code when one is set
  assert.deepEqual(all.rows.map((r) => r.code), all.rows.map((r) => r.code).slice().sort((a, b) => a.localeCompare(b, "en", { numeric: true })));
  const own = bookAccounts(FINANCE_COST_CATEGORIES, FINANCE_FUNDING_CATEGORIES, { BANK: "8400" });
  assert.equal(trialBalance(lines, own, "2026-09").rows.find((r) => r.key === "BANK").code, "8400");
});

test("Books: the year starts the month after the company's year end; the ledger loads into Sage and Xero", () => {
  assert.equal(yearStart("2026-10", "02-28"), "2026-03");
  assert.equal(yearStart("2026-02", "02-28"), "2025-03");
  assert.equal(yearStart("2026-10", null), "2026-01");
  assert.equal(yearStart("2026-06", "06-30"), "2025-07");
  assert.deepEqual(monthsBetween("2026-11", "2027-01"), ["2026-11", "2026-12", "2027-01"]);
  assert.deepEqual(monthsBetween("2026-11", "2026-10"), []);
  assert.equal(monthEnd("2026-02"), "2026-02-28");
  const out = ledgerForExport(lines, accounts);
  const sage = journalCsv(out, { target: "sage", from: "2026-09", to: "2026-10" }).csv.split("\r\n");
  assert.match(sage[0], /Date,Reference,Account,Account name,Description,Debit,Credit/);
  assert.ok(sage.some((l) => /^14\/09\/2026,J\d{4},5\d{3},Travel and fuel,.*POS Purchase Uber.*,300\.00,$/.test(l)), sage.filter((l) => /Uber/.test(l)).join("|"));
  const xero = journalCsv(out, { target: "xero" }).csv;
  assert.match(xero, /\*Narration,\*Date,Description,\*AccountCode/);
  const sum = (csv) => csv.split("\r\n").slice(1).filter(Boolean).reduce((t, l) => t + Number(l.split(",").slice(-3)[0]), 0);
  assert.equal(Math.round(sum(xero) * 100), 0, "Xero's amounts (debit plus, credit minus) add up to nothing");
});

test("Books: read by the owner and the accountant, codes changed by the owner only; the page and both portals carry it", async () => {
  const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
  const [routes, page, owner, team] = await Promise.all([read("../src/routes.super-finance.js"), read("../public/super/finance.js"), read("../public/super/beta.html"), read("../public/super/team-beta.html")]);
  assert.match(routes, /router\.get\("\/finance\/books", requireFinanceRead/); assert.match(routes, /router\.get\("\/finance\/books\/ledger", requireFinanceRead/);
  assert.match(routes, /router\.put\("\/finance\/books\/codes", requireOwner/);
  assert.match(page, /function renderBooks\(host, fresh\)/); assert.match(page, /if\(hosts\.books\) renderBooks\(hosts\.books,true\)/);
  for (const html of [owner, team]) { assert.match(html, /<span class="qa-label">Books<\/span>/); assert.match(html, /data-page="finbooks"><div id="suFinBooks">/); assert.match(html, /books:\$\('suFinBooks'\)/); }
});
