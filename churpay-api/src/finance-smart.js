// Finance that notices things by itself (founder 2026-11-17: "how smart is owner finance?" → "build but add ai on my
// finance"). Three things, all worked out from what is already recorded, none of them writes anything:
//   1. notices: a cost charged twice, higher than usual, gone up or not paid yet
//   2. cash ahead: the bank balance at each month end for the next six months
//   3. bank import: a line is sorted the way the same payee was sorted last time; CHUR AI sorts the ones never seen
// The pieces here are plain functions so they can be tested without a database.
import { askModel, salesAiOn } from "./sales-ai.js";

const NOISE = new Set(["pty", "ltd", "the", "pos", "purchase", "card", "payment", "debit", "order", "www", "com", "inv", "ref", "and"]);
/** "CANVA* 04417" and "Canva 04418" are the same payee: the first two real words, no numbers */
export function payeeKey(description) {
  const words = String(description || "").toLowerCase().replace(/[^a-z]+/g, " ").split(" ").filter((w) => w.length >= 3 && !NOISE.has(w));
  return words.slice(0, 2).join(" ");
}
const monthOf = (d) => String(d instanceof Date ? d.toISOString() : d).slice(0, 7);
const dayOf = (d) => String(d instanceof Date ? d.toISOString() : d).slice(0, 10);
const addMonths = (ym, n) => { const d = new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + n, 1)); return d.toISOString().slice(0, 7); };
const daysBetween = (a, b) => Math.round(Math.abs(new Date(`${a}T00:00:00Z`) - new Date(`${b}T00:00:00Z`)) / 86400000);
const nameOf = (key) => key.replace(/\b[a-z]/g, (c) => c.toUpperCase());
const median = (list) => { const s = list.slice().sort((a, b) => a - b); const mid = Math.floor(s.length / 2); return s.length % 2 ? s[mid] : Math.round((s[mid - 1] + s[mid]) / 2); };

// "Vodacom" on the statement is the "Vodacom contract" entered as a monthly cost: one name starts the other
const samePayee = (a, b) => a === b || a.startsWith(`${b} `) || b.startsWith(`${a} `);
/**
 * A repeating cost that also came through as its own line in a month counts once: the line is what was really paid,
 * so the repeating cost is left out of that month (founder 2026-11-18, 'fix all'). Same payee, and the line is between
 * half and double the repeating amount, so a small extra purchase from the same payee does not cancel the contract.
 * Returns (entry, "YYYY-MM") → true when that repeating cost is replaced in that month.
 */
export function bankReplaces(entries) {
  const byMonth = new Map();
  for (const e of entries || []) {
    if (e.recurring || e.kind === "FUNDING") continue;
    const key = payeeKey(e.description); if (!key) continue;
    const m = monthOf(e.spentOn);
    if (!byMonth.has(m)) byMonth.set(m, []);
    byMonth.get(m).push({ key, cents: Number(e.amountCents) });
  }
  return (e, month) => {
    if (!e.recurring || e.kind === "FUNDING") return false;
    const keys = [payeeKey(e.supplier), payeeKey(e.description)].filter(Boolean); const amount = Number(e.amountCents);
    return (byMonth.get(month) || []).some((x) => keys.some((k) => samePayee(k, x.key)) && x.cents >= amount * 0.5 && x.cents <= amount * 2);
  };
}

/** what each payee was last sorted as: Map key → { kind, category }. Entries newest first. */
export function rememberedCategories(entries) {
  const memory = new Map();
  for (const e of entries || []) {
    if (e.recurring) continue;
    const key = payeeKey(e.description);
    if (key && !memory.has(key)) memory.set(key, { kind: e.kind === "FUNDING" ? "FUNDING" : "COST", category: e.category });
  }
  return memory;
}

/** each bank line with the choice it gets and why: 'same' (as last time), 'counted' (Paystack money in), 'new' */
export function sortLines(lines, memory) {
  return (lines || []).map((l) => {
    const out = Number(l.cents) < 0;
    const mem = memory.get(payeeKey(l.description));
    if (mem && (mem.kind === "COST") === out) return { choice: `${out ? "C" : "F"}:${mem.category}`, why: "same" };
    if (!out) return { choice: "SKIP", why: /paystack/i.test(String(l.description || "")) ? "counted" : "new" };
    return { choice: null, why: "new" };
  });
}

/** CHUR AI picks a kind for the cost lines never seen before; { index: category }. Never fails the import. */
export async function aiSortLines(db, { lines, categories, actor, fetchImpl, env = process.env }) {
  const list = (lines || []).slice(0, 60);
  const keys = Object.keys(categories || {});
  if (!list.length || !keys.length || !salesAiOn(env)) return {};
  try {
    const answer = await askModel(db, {
      surface: "crm_finance_sort", actor, fetchImpl, env, maxTokens: 900, name: "sorted",
      schema: { type: "object", additionalProperties: false, required: ["lines"], properties: { lines: { type: "array", items: {
        type: "object", additionalProperties: false, required: ["i", "category"], properties: { i: { type: "integer" }, category: { type: "string", enum: keys } } } } } },
      instructions: "These are lines from the bank statement of Churpay, a South African software company (a giving app and church software). "
        + "Each is money the company paid. Choose the one kind of cost that fits each line best. Use OTHER when nothing fits. "
        + `The kinds: ${keys.map((k) => `${k} = ${categories[k]}`).join("; ")}.`,
      input: list.map((l, i) => `${i} | ${String(l.description || "").slice(0, 120)} | R${(Math.abs(Number(l.cents)) / 100).toFixed(2)}`).join("\n"),
    });
    const out = {};
    for (const row of answer?.lines || []) if (Number.isInteger(row.i) && row.i >= 0 && row.i < list.length && keys.includes(row.category)) out[row.i] = row.category;
    return out;
  } catch { return {}; }
}

/**
 * What to look at, from the costs entered one by one or imported from the bank (a repeating cost is the same every
 * month, so it only shows when a bank line for the same payee was added too). `done` holds the ids marked fine.
 */
export function noticeCosts(entries, today, done = new Set()) {
  const month = today.slice(0, 7);
  const costs = (entries || []).filter((e) => e.kind !== "FUNDING");
  const groups = new Map();
  for (const e of costs) {
    if (e.recurring) continue;
    const key = payeeKey(e.description); if (!key) continue;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push({ id: e.id, day: dayOf(e.spentOn), month: monthOf(e.spentOn), cents: Number(e.amountCents) });
  }
  const repeating = new Map();
  for (const e of costs) {
    if (!e.recurring) continue;
    const stop = e.endMonth ? monthOf(e.endMonth) : null;
    if (monthOf(e.spentOn) > month || (stop && stop < month)) continue;
    for (const key of new Set([payeeKey(e.supplier), payeeKey(e.description)])) if (key && !repeating.has(key)) repeating.set(key, e);
  }
  const out = [];
  const add = (n) => { if (!done.has(n.id)) out.push(n); };
  for (const [key, items] of groups) {
    const name = nameOf(key);
    const inMonth = (m) => items.filter((x) => x.month === m);
    const total = (m) => inMonth(m).reduce((t, x) => t + x.cents, 0);
    const now = inMonth(month);
    // 1 charged twice: the same amount within three days, in the last five weeks
    const recent = items.filter((x) => daysBetween(x.day, today) <= 35).sort((a, b) => a.day.localeCompare(b.day));
    for (let i = 1; i < recent.length; i += 1) {
      const a = recent[i - 1], b = recent[i];
      if (a.cents === b.cents && daysBetween(a.day, b.day) <= 3) { add({ id: `twice:${key}:${a.day}:${a.cents}`, kind: "TWICE", name, amountCents: a.cents, days: [a.day, b.day], entryId: b.id }); break; }
    }
    // a repeating cost for the same payee: Finance counts the line in its place, so there is nothing to look at,
    // and a month with no line yet is not late (the repeating cost is counted)
    const repKey = [...repeating.keys()].find((k) => samePayee(k, key));
    const rep = repKey ? repeating.get(repKey) : null;
    const before = [1, 2, 3, 4, 5, 6].map((n) => addMonths(month, -n));
    const past = before.map(total);
    if (now.length) {
      // 3 gone up: the same price two months running, and more this month
      if (now.length === 1 && past[0] > 0 && past[0] === past[1] && now[0].cents > past[0]) {
        add({ id: `up:${key}:${month}`, kind: "UP", name, amountCents: now[0].cents, wasCents: past[0], wasMonth: before[0], entryId: now[0].id });
      } else {
        // 4 higher than usual: a third above the middle of at least three earlier months, and by R100 or more
        const seen = past.filter((c) => c > 0);
        if (seen.length >= 3) { const usual = median(seen); if (total(month) > usual * 1.3 && total(month) - usual >= 10000) add({ id: `high:${key}:${month}`, kind: "HIGH", name, amountCents: total(month), usualCents: usual, entryId: now[0].id }); }
      }
    } else if (past[0] > 0 && past[1] > 0 && past[2] > 0 && !rep) {
      // 5 not paid yet: paid in each of the last three months, and its usual day passed three days ago
      const usualDay = Math.max(...before.slice(0, 3).map((m) => Math.max(...inMonth(m).map((x) => Number(x.day.slice(8, 10))))));
      if (Number(today.slice(8, 10)) > usualDay + 3) add({ id: `late:${key}:${month}`, kind: "LATE", name, amountCents: past[0], usualDay, entryId: inMonth(before[0])[0].id });
    }
  }
  const ORDER = { TWICE: 0, UP: 2, HIGH: 3, LATE: 4 };
  return out.sort((a, b) => ORDER[a.kind] - ORDER[b.kind] || b.amountCents - a.amountCents).slice(0, 8);
}

/**
 * Cash at each month end: the two months behind, this month (today's cash) and the next six. Ahead, each month takes
 * the average income of the last three full months, less the repeating costs due that month, the average of every
 * other cost over those three months, and the loan instalments still owed. Null until there is a bank balance.
 * rows: Finance's months, the month in progress last. entryMonths: the rule for which months a cost counts in.
 */
export function cashAhead({ rows, entries, loans = [], cash, entryMonths, ahead = 6 }) {
  if (cash == null || !rows?.length) return null;
  const month = rows[rows.length - 1].month;
  const repeating = (entries || []).filter((e) => e.kind !== "FUNDING" && e.recurring);
  const replaced = bankReplaces(entries);
  const repeatingIn = (m) => repeating.reduce((t, e) => t + (entryMonths(e, [m]).length && !replaced(e, m) ? Number(e.amountCents) : 0), 0);
  const full = rows.slice(0, -1).slice(-3);
  const mean = (list) => (list.length ? Math.round(list.reduce((a, b) => a + b, 0) / list.length) : 0);
  const income = mean(full.map((r) => r.income.total));
  const other = Math.max(0, mean(full.map((r) => r.costs.total - repeatingIn(r.month) - Number(r.costs.byCategory?.LOAN_INTEREST || 0))));
  const team = mean(full.map((r) => Number(r.costs.team || 0)));
  const flow = (r) => r.profit + r.funding - (r.loanRepaid || 0);
  const points = [];
  let back = cash;
  for (let i = rows.length - 1; i >= Math.max(1, rows.length - 2); i -= 1) { back -= flow(rows[i]); points.unshift({ month: rows[i - 1].month, cashCents: back, kind: "past" }); }
  points.push({ month, cashCents: cash, kind: "now" });
  const owed = loans.map((l) => ({ left: Number(l.balanceCents || 0), inst: Number(l.instalmentCents || 0) }));
  let running = cash, known = null;
  for (let n = 1; n <= ahead; n += 1) {
    const m = addMonths(month, n);
    let instalments = 0;
    for (const l of owed) { const pay = Math.min(l.left, l.inst); l.left -= pay; instalments += pay; }
    const fixed = repeatingIn(m);
    if (n === 1) known = fixed + team + instalments;
    running += income - fixed - other - instalments;
    points.push({ month: m, cashCents: running, kind: "ahead" });
  }
  const future = points.filter((p) => p.kind === "ahead");
  const lowest = future.reduce((a, p) => (p.cashCents < a.cashCents ? p : a), future[0]);
  const out = future.find((p) => p.cashCents < 0);
  return { points, lowest: { month: lowest.month, cashCents: lowest.cashCents }, knownCents: known, runsOutMonth: out ? out.month : null, incomeCents: income };
}

const MONTH_WORD = "jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec";
/**
 * A bank line's name as a person would say it (founder 2026-11-18, the Costs list): "POS Purchase Dl*Uber 400568*7999
 * 29 Oct" is "Uber"; "31 Oct 102.00 1,212.69 Cr" has no name at all, so it takes the fallback ("Bank fee"). Only for
 * showing: the bank's own words stay saved, and stay what an import is matched against.
 */
export function tidyBankName(description, fallback = "Bank line") {
  let s = String(description || "")
    .replace(/\b\d{4,6}\*+\d{4}\b/g, " ") // the card number
    .replace(new RegExp(`\\b\\d{1,2} ?(${MONTH_WORD})[a-z]*\\b( \\d{4}\\b)?`, "gi"), " ") // a date
    .replace(/\b\d[\d ,]*[.,]\d{2}\b/g, " ") // amounts and balances
    .replace(/\b(cr|dr)\b/gi, " ")
    .replace(/[*#]+(?![a-z])/gi, " ")
    .replace(/^\s*(pos purchase|card purchase|purchase|debit order|magtape debit|internet pmt to|payment to|pmt to|eft to)\b/i, " ")
    .replace(/\b[a-z]{1,3}\*(?=[a-z])/gi, "") // the card processor's mark: Dl*, Sq*, Pp*
    .replace(/[*#]+/g, " ").replace(/\b\d{3,}\b/g, " ").replace(/\s+/g, " ").trim();
  if (!/[a-z]{3}/i.test(s)) return fallback;
  if (s === s.toUpperCase()) s = s.toLowerCase().replace(/\b[a-z]/g, (c) => c.toUpperCase());
  return s.slice(0, 80);
}

/**
 * The bank balance at each month end, read from an imported statement (founder 2026-11-18: Books and cash wait for a
 * month-end balance; "make the bank import fill it in by itself"). Each line may carry the balance after it
 * (balanceCents). The last such line of a month is that month's closing balance, for months that are over. A month
 * that already has a balance saved is left alone. Lines come in the statement's order, oldest or newest first.
 */
export function monthEndBalances(lines, today, saved = []) {
  const list = (lines || []).filter((l) => /^\d{4}-\d{2}-\d{2}/.test(String(l?.date || "")));
  if (list.length > 1 && String(list[0].date) > String(list[list.length - 1].date)) list.reverse();
  const have = new Set((saved || []).map((d) => String(d).slice(0, 7)));
  const last = new Map();
  for (const l of list) { if (l.balanceCents == null || !Number.isFinite(Number(l.balanceCents))) continue; last.set(String(l.date).slice(0, 7), Math.round(Number(l.balanceCents))); }
  const out = [];
  for (const [month, cents] of last) {
    if (month >= today.slice(0, 7) || have.has(month)) continue;
    const end = new Date(Date.UTC(Number(month.slice(0, 4)), Number(month.slice(5, 7)), 0)).getUTCDate();
    out.push({ onDate: `${month}-${String(end).padStart(2, "0")}`, balanceCents: cents });
  }
  return out.sort((a, b) => a.onDate.localeCompare(b.onDate));
}
