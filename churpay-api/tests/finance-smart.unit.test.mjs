import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; nothing here runs a query
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { payeeKey, rememberedCategories, sortLines, noticeCosts, cashAhead, aiSortLines } = await import("../src/finance-smart.js");
const { entryMonths } = await import("../src/routes.super-finance.js");

const cost = (id, description, spentOn, amountCents, more = {}) => ({ id, kind: "COST", category: "TECH", description, spentOn, amountCents, recurring: false, ...more });

test("Finance: the same payee is the same key whatever numbers the bank adds (founder 2026-11-17)", () => {
  assert.equal(payeeKey("CANVA* 04417"), "canva");
  assert.equal(payeeKey("Canva 04418"), "canva");
  assert.equal(payeeKey("GOOGLE CLOUD EMEA"), "google cloud");
  assert.equal(payeeKey("POS PURCHASE VODACOM 0821234"), "vodacom");
  assert.equal(payeeKey("12345"), "");
});

test("Finance import: a payee sorted before gets the same kind; Paystack money in is already counted; the rest is new", () => {
  const memory = rememberedCategories([
    cost("a", "GOOGLE CLOUD EMEA", "2026-10-03", 265000),
    cost("b", "GOOGLE CLOUD EMEA", "2026-09-03", 265000, { category: "OTHER" }), // older: the newest choice wins
    { id: "c", kind: "FUNDING", category: "OWNER", description: "TRANSFER FROM MZIZI", spentOn: "2026-09-01", amountCents: 500000, recurring: false },
    cost("d", "Google Cloud", "2026-01-01", 265000, { recurring: true, category: "MESSAGING" }), // a repeating cost is not a bank line
  ]);
  const sorted = sortLines([
    { description: "GOOGLE CLOUD EMEA 99", cents: -389000 },
    { description: "BRIGHT SIGNS PTY", cents: -320000 },
    { description: "PAYSTACK SETTLEMENT", cents: 742080 },
    { description: "TRANSFER FROM MZIZI", cents: 100000 },
    { description: "REFUND GOOGLE CLOUD", cents: 5000 },
  ], memory);
  assert.deepEqual(sorted, [
    { choice: "C:TECH", why: "same" },
    { choice: null, why: "new" },
    { choice: "SKIP", why: "counted" },
    { choice: "F:OWNER", why: "same" },
    { choice: "SKIP", why: "new" },
  ]);
});

test("Finance import: CHUR AI sorts the new lines, and a failure or a made-up kind never breaks the import", async () => {
  const env = { OPENAI_API_KEY: "test" };
  const db = { one: async () => ({ n: 0 }), none: async () => {}, oneOrNone: async () => null };
  const reply = (lines) => async () => ({ ok: true, status: 200, json: async () => ({ model: "m", output: [{ type: "message", content: [{ type: "output_text", text: JSON.stringify({ lines }) }] }] }) });
  const lines = [{ description: "BRIGHT SIGNS PTY", cents: -320000 }, { description: "ENGEN N1", cents: -80000 }];
  const categories = { TECH: "Software", TRAVEL: "Travel", MARKETING: "Marketing", OTHER: "Other" };
  assert.deepEqual(await aiSortLines(db, { lines, categories, env, fetchImpl: reply([{ i: 0, category: "MARKETING" }, { i: 1, category: "TRAVEL" }, { i: 7, category: "TECH" }, { i: 1, category: "NOPE" }]) }), { 0: "MARKETING", 1: "TRAVEL" });
  assert.deepEqual(await aiSortLines(db, { lines, categories, env, fetchImpl: async () => { throw new Error("down"); } }), {});
  assert.deepEqual(await aiSortLines(db, { lines, categories, env: {}, fetchImpl: reply([{ i: 0, category: "TECH" }]) }), {}, "off without a key");
});

test("Finance notices: charged twice, gone up, higher than usual, not paid yet; marked fine stays away", () => {
  const today = "2026-11-17";
  const entries = [
    // charged twice
    cost("t1", "CANVA* 04417", "2026-11-03", 24500), cost("t2", "CANVA* 04418", "2026-11-04", 24500),
    // higher than usual: about R2 650 in earlier months, R3 890 now
    cost("h0", "GOOGLE CLOUD EMEA", "2026-11-03", 389000), cost("h1", "GOOGLE CLOUD EMEA", "2026-10-03", 265000), cost("h2", "GOOGLE CLOUD EMEA", "2026-09-03", 262000), cost("h3", "GOOGLE CLOUD EMEA", "2026-08-03", 268000),
    // gone up: the same price two months running, more this month
    cost("u0", "OFFICE RENT BRYANSTON", "2026-11-01", 715000), cost("u1", "OFFICE RENT BRYANSTON", "2026-10-01", 650000), cost("u2", "OFFICE RENT BRYANSTON", "2026-09-01", 650000),
    // not paid yet: three months running around the 12th, nothing this month
    cost("l1", "METRICOOL", "2026-10-12", 42000), cost("l2", "METRICOOL", "2026-09-11", 42000), cost("l3", "METRICOOL", "2026-08-12", 42000),
    // also a monthly cost
    cost("b0", "VODACOM 0821234", "2026-11-09", 59900), cost("b1", "Vodacom contract", "2026-06-01", 59900, { recurring: true }),
    // quiet: a small rise, a one-off, and money in
    cost("q1", "RESEND", "2026-11-02", 38000), cost("q2", "RESEND", "2026-10-02", 36000), cost("q3", "RESEND", "2026-09-02", 37000), cost("q4", "RESEND", "2026-08-02", 36500),
    cost("q5", "BRIGHT SIGNS PTY", "2026-11-10", 320000),
    { id: "f1", kind: "FUNDING", category: "OWNER", description: "CANVA REFUND", spentOn: "2026-11-05", amountCents: 24500, recurring: false },
  ];
  const got = noticeCosts(entries, today);
  assert.deepEqual(got.map((n) => `${n.kind} ${n.name}`), ["TWICE Canva", "UP Office Rent", "HIGH Google Cloud", "LATE Metricool"]);
  const by = Object.fromEntries(got.map((n) => [n.kind, n]));
  assert.deepEqual(by.TWICE.days, ["2026-11-03", "2026-11-04"]); assert.equal(by.TWICE.entryId, "t2");
  assert.equal(by.UP.wasCents, 650000); assert.equal(by.UP.wasMonth, "2026-10");
  assert.equal(by.HIGH.usualCents, 265000); assert.equal(by.LATE.usualDay, 12);
  // before its usual day has passed nothing is late
  assert.ok(!noticeCosts(entries, "2026-11-14").some((n) => n.kind === "LATE"));
  // marked fine
  assert.ok(!noticeCosts(entries, today, new Set([by.TWICE.id])).some((n) => n.kind === "TWICE"));
  assert.match(by.TWICE.id, /^twice:/); assert.match(by.LATE.id, /^late:metricool:2026-11$/);
});

test("Finance cash ahead: today's cash, less repeating costs, the usual other costs and loan instalments, plus the usual income", () => {
  const row = (month, income, costs, more = {}) => ({ month, income: { total: income }, costs: { total: costs, team: 2000000, byCategory: {} }, profit: income - costs, funding: 0, loanRepaid: 0, ...more });
  const rows = [row("2026-08", 3000000, 6000000), row("2026-09", 3000000, 6000000), row("2026-10", 3000000, 6000000), row("2026-11", 1000000, 2000000)];
  const entries = [cost("r", "Servers", "2026-01-01", 1000000, { recurring: true }), cost("y", "Domain", "2026-02-01", 500000, { recurring: true, yearly: true })];
  const a = cashAhead({ rows, entries, loans: [{ balanceCents: 250000, instalmentCents: 100000 }], cash: 20000000, entryMonths });
  // other costs = 60 000 − 10 000 repeating = 50 000 a month; income 30 000; so a month is −30 000, and the loan on top
  assert.deepEqual(a.points.map((p) => [p.month, p.cashCents, p.kind]), [
    ["2026-09", 24000000, "past"], ["2026-10", 21000000, "past"], ["2026-11", 20000000, "now"],
    ["2026-12", 16900000, "ahead"], ["2027-01", 13800000, "ahead"], ["2027-02", 10250000, "ahead"], // Feb: the yearly domain, the last R500 of the loan
    ["2027-03", 7250000, "ahead"], ["2027-04", 4250000, "ahead"], ["2027-05", 1250000, "ahead"],
  ]);
  assert.deepEqual(a.lowest, { month: "2027-05", cashCents: 1250000 });
  assert.equal(a.knownCents, 1000000 + 2000000 + 100000);
  assert.equal(a.runsOutMonth, null);
  assert.equal(cashAhead({ rows, entries, cash: null, entryMonths }), null, "nothing until there is a bank balance");
  assert.equal(cashAhead({ rows, entries: [], cash: 5000000, entryMonths }).runsOutMonth, "2027-01");
});

test("Finance: the new routes are owner only, the page shows both cards and CHUR AI reads Finance's figures", async () => {
  const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
  const [routes, page, tools, ai] = await Promise.all([read("../src/routes.super-finance.js"), read("../public/super/finance.js"), read("../public/super/portal-tools.js"), read("../src/routes.ai.js")]);
  assert.match(routes, /"\/finance\/notices\/done",\s*requireOwner/); assert.match(routes, /"\/finance\/import\/sort",\s*requireOwner/);
  assert.match(routes, /notices, ahead,/);
  assert.match(page, /smart\.appendChild\(noticesCard\(\)\); smart\.appendChild\(aheadCard\(\)\)/);
  assert.match(page, /request\('\/finance\/import\/sort'/); assert.match(page, /snapshot:snapshot/);
  // every working button stays: the five the page had, and Ask AI after them
  assert.match(page, /\[add,subs,fund,imp,bal,readOnly\(\)\?null:ask\]/);
  assert.match(tools, /base\.finance = fin/); assert.match(tools, /FINANCE_PROMPTS/);
  assert.match(ai, /the company's own income, costs, cash/);
});

test("Finance costs: a bank line gets a name a person would say; the bank's words stay saved (founder 2026-11-18)", async () => {
  const { tidyBankName } = await import("../src/finance-smart.js");
  assert.equal(tidyBankName("POS Purchase Dl*Uber 400568*7999 29 Oct", "x"), "Uber");
  assert.equal(tidyBankName("31 Oct 102.00 1,212.69 Cr", "Bank fee"), "Bank fee");
  assert.equal(tidyBankName("28 Oct 8.00 460.95 Cr", "Bank fee"), "Bank fee");
  assert.equal(tidyBankName("CANVA* 04417", "x"), "Canva");
  assert.equal(tidyBankName("Debit Order VODACOM 0821234567", "x"), "Vodacom");
  assert.equal(tidyBankName("Payment To Bright Signs Pty 12 Nov 2026", "x"), "Bright Signs Pty");
  assert.equal(tidyBankName("Google Workspace", "x"), "Google Workspace");
  const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
  const [routes, page] = await Promise.all([read("../src/routes.super-finance.js"), read("../public/super/finance.js")]);
  // only bank lines are renamed, and only in what the page is sent
  assert.match(routes, /e\.source === "BANK" \? \{ \.\.\.e, name: tidyBankName\(e\.description/);
  // the Costs list: search and kind, repeating costs apart, a card a month with its kinds, earlier months as rows
  for (const piece of ["'Every month'", "'Every year'", "'Earlier months'", "costView.open[m]=true", "function kindRows(c, list, scope, repeating, open)", "LockUI.rows('fin-sub')", "si.type='search'", "from the bank this month"]) assert.ok(page.includes(piece), piece);
  // every line keeps Edit and Delete, and the form still opens on the bank's own words
  assert.match(page, /function entryActs\(e\)\{ return readOnly\(\)\?\[\]:\[\{label:'Edit'.*\{label:'Delete',cls:'danger'/);
  assert.match(page, /title:e\?'Edit '\+e\.description/);
  assert.ok(!page.includes("What you added"));
});

test("Finance: a repeating cost that also came through as its own line counts once (founder 2026-11-18, 'fix all')", async () => {
  const { bankReplaces } = await import("../src/finance-smart.js");
  const { createMoney } = await import("../src/routes.super-finance.js");
  const entries = [
    cost("r1", "Vodacom contract", "2026-06-01", 59900, { recurring: true, category: "OFFICE" }),
    cost("r2", "Google Workspace", "2026-06-01", 40000, { recurring: true }),
    cost("b1", "VODACOM 0821234", "2026-10-09", 61250, { category: "OFFICE" }), // the contract, as the bank charged it
    cost("b2", "VODACOM AIRTIME", "2026-11-03", 5000, { category: "OFFICE" }),  // a small extra: not the contract
    { id: "f", kind: "FUNDING", category: "OWNER", description: "Google Workspace refund", spentOn: "2026-10-05", amountCents: 40000, recurring: false },
  ];
  const replaced = bankReplaces(entries);
  assert.equal(replaced(entries[0], "2026-10"), true);
  assert.equal(replaced(entries[0], "2026-11"), false, "a small extra purchase does not cancel the contract");
  assert.equal(replaced(entries[0], "2026-09"), false);
  assert.equal(replaced(entries[1], "2026-10"), false, "money in is not a cost line");
  assert.equal(replaced(entries[2], "2026-10"), false, "only a repeating cost is replaced");
  // the month's costs: October has the bank's R612,50 for Vodacom and not the R599 as well
  const db = { any: async (sql) => (/from finance_entries/.test(sql) ? entries : []), one: async () => ({}), oneOrNone: async () => null, none: async () => {}, manyOrNone: async () => [] };
  const rows = await createMoney(db).money(["2026-09", "2026-10", "2026-11"]);
  assert.deepEqual(rows.map((r) => r.costs.byCategory.OFFICE), [59900, 61250, 59900 + 5000]);
  assert.deepEqual(rows.map((r) => r.costs.total), [99900, 101250, 104900]);
});

test("Finance import: the month-end bank balance is read from the statement (founder 2026-11-18, 'Yes, do that')", async () => {
  const { monthEndBalances } = await import("../src/finance-smart.js");
  const { parseStatementPdfText } = await import("../src/routes.payments.js");
  const lines = [
    { date: "2026-09-29", balanceCents: 250000 }, { date: "2026-09-30", balanceCents: null },
    { date: "2026-10-30", balanceCents: 131469 }, { date: "2026-10-31", balanceCents: 121269 }, { date: "2026-10-31", balanceCents: 116469 },
    { date: "2026-11-03", balanceCents: 90000 },
  ];
  // the last line of each finished month; November is still running
  assert.deepEqual(monthEndBalances(lines, "2026-11-18"), [{ onDate: "2026-09-30", balanceCents: 250000 }, { onDate: "2026-10-31", balanceCents: 116469 }]);
  // a statement printed newest first reads the same
  assert.deepEqual(monthEndBalances(lines.slice().reverse(), "2026-11-18"), [{ onDate: "2026-09-30", balanceCents: 250000 }, { onDate: "2026-10-31", balanceCents: 116469 }]);
  // a month that already has a balance is left alone; a statement with no balances offers nothing
  assert.deepEqual(monthEndBalances(lines, "2026-11-18", ["2026-10-31"]), [{ onDate: "2026-09-30", balanceCents: 250000 }]);
  assert.deepEqual(monthEndBalances([{ date: "2026-10-31", cents: -100 }], "2026-11-18"), []);
  // the PDF reader hands each line its balance, overdrawn as a minus
  const rows = parseStatementPdfText("Statement period 1 October 2026 to 31 October 2026\n01 Oct 2026 Opening balance 2,000.00 Cr\n30 Oct 2026 POS Purchase Uber 189.95 1,810.05 Cr\n31 Oct 2026 Monthly fee 102.00 1,708.05 Cr\n31 Oct 2026 48.00 1,660.05 Cr\n").rows;
  assert.deepEqual(rows.map((r) => r.balance), [1810.05, 1708.05, 1660.05]);
  const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
  const [routes, page, csv] = await Promise.all([read("../src/routes.super-finance.js"), read("../public/super/finance.js"), read("../public/admin/statement-csv.js")]);
  assert.match(csv, /balance:\(balanceIdx >= 0 && String\(cols\[balanceIdx\] \|\| ''\)\.trim\(\)\) \? parseStatementAmount\(cols\[balanceIdx\]\) : null/);
  assert.match(routes, /res\.json\(\{ lines: sorted, ai, balances \}\)/);
  assert.match(page, /label:'Month-end bank balance',type:'custom'/);
  // ticked by the owner, saved through the same route as the Bank balance button
  assert.match(page, /request\('\/finance\/bank-balances',\{method:'POST',body:\{balanceCents:x\.balanceCents,onDate:x\.onDate/);
});
