// Finance: the business's money in one owner tab (founder 2026-10-07: "a financial management tab in owner so that we
// can have all the financial happenings in the business and projections that we can show investors, without searching
// for spreadsheets all over"). Income is read from Churpay's own records; team pay from Team pay; every other cost is
// added once (monthly ones repeat) or imported from the bank statement. Projections are the funding model behind the
// investor deck (src/data/finance-plan.json, from brand/documents/funding/model.py). Owner only.
import { PLAN_PRICE_CENTS } from "./plan-prices.js";
import express from "express";
import { catchUpLoans, loanSummary, splitPayment, instalmentFor, todayInSa, LOAN_COLUMNS, PAYMENT_COLUMNS } from "./finance-loans.js";
import { readFileSync } from "node:fs";
import { planResponse } from "./plan-fragment.js";
import { paystackCheckSummary } from "./paystack-fee-check.js";
import { bookAccounts, buildLedger, trialBalance, statements, ledgerForExport, monthsBetween, yearStart, addMonths } from "./finance-books.js";
import { journalCsv } from "./finance-close.js";
import { noticeCosts, cashAhead, rememberedCategories, sortLines, aiSortLines, tidyBankName, bankReplaces, monthEndBalances } from "./finance-smart.js";

const TZ = "Africa/Johannesburg";
const PLAN = JSON.parse(readFileSync(new URL("./data/finance-plan.json", import.meta.url), "utf8"));
// the CP Bank business plan (founder 2026-10-10: "add CP bank plan in finance tab"); owner only, opened in the portal's viewer
const CP_BANK_PLAN = readFileSync(new URL("./data/cp-bank-plan.html", import.meta.url), "utf8");
export const FINANCE_COST_CATEGORIES = Object.freeze({
  TECH: "Servers and software",
  MESSAGING: "WhatsApp, SMS and email",
  APPS: "App stores and developer accounts",
  MARKETING: "Marketing and events",
  TRAVEL: "Travel and fuel",
  OFFICE: "Office, phones and data",
  PROFESSIONAL: "Accountant, legal and registrations",
  HARDWARE: "Church kit stock",
  BANK: "Bank and card fees",
  LOAN_INTEREST: "Loan interest",
  SALARIES_OTHER: "People paid outside Team pay",
  OTHER: "Other",
});
export const FINANCE_FUNDING_CATEGORIES = Object.freeze({ INVESTMENT: "Investment", LOAN: "Loan", OWNER: "Money the founder put in", GRANT: "Grant" });

class Failure extends Error { constructor(status, message) { super(message); this.status = status; } }
const failure = (status, message) => new Failure(status, message);
const wrap = (fn) => async (req, res) => {
  try { await fn(req, res); } catch (e) {
    if (e?.code === "42P01") return res.status(503).json({ error: "Finance is being set up. Run migrations and retry." });
    if (e instanceof Failure) return res.status(e.status).json({ error: e.message });
    console.error("[super/finance]", e?.message || e, e?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
};
const text = (v, max = 300) => String(v ?? "").trim().slice(0, max);
const cents = (v) => { const n = Math.round(Number(v)); return Number.isFinite(n) ? n : NaN; };
const isDate = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v || ""));
const uuid = (v) => { if (!/^[0-9a-f-]{36}$/i.test(String(v || ""))) throw failure(400, "Invalid record reference."); return v; };

// the month a cost or income counts in, in church time
export const MONTH_OF = (col) => `to_char(date_trunc('month', (${col} at time zone '${TZ}')), 'YYYY-MM')`;
// the same rule as the CRM's plan vs actual: online gifts, paid, not subscriptions or tickets, demo churches left out
export const NOT_DEMO = (col) => `${col} not in (select id from churches where coalesce(is_demo, false) = true)`;
export const ONLINE_GIFT_SQL = `
  t.provider in ('paystack', 'payfast')
  and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
  and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), 'DIRECT_APP'))
      not in ('CHURPAY_GROWTH_SUBSCRIPTION', 'EVENT_TICKET')
  and ${NOT_DEMO("t.church_id")}`;

export function monthList(count, now = new Date()) {
  const local = new Date(now.toLocaleString("en-US", { timeZone: TZ }));
  const out = [];
  for (let i = count - 1; i >= 0; i -= 1) {
    const d = new Date(local.getFullYear(), local.getMonth() - i, 1);
    out.push(`${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`);
  }
  return out;
}
// a cost entered once counts in its month; a monthly one in every month from its start until it stops
// (a yearly one in the same month every year)
export function entryMonths(entry, months) {
  const start = String(entry.spentOn instanceof Date ? entry.spentOn.toISOString() : entry.spentOn).slice(0, 7);
  if (!entry.recurring) return months.includes(start) ? [start] : [];
  const stop = entry.endMonth ? String(entry.endMonth instanceof Date ? entry.endMonth.toISOString() : entry.endMonth).slice(0, 7) : null;
  return months.filter((m) => m >= start && (!stop || m <= stop) && (!entry.yearly || m.slice(5) === start.slice(5)));
}
// months of runway: cash left over the average loss of the last three full months (none when profitable)
export function runwayMonths(cashCents, monthlyProfitCents) {
  const recent = monthlyProfitCents.slice(-4, -1).filter((n) => Number.isFinite(n));
  if (!recent.length) return null;
  const burn = -recent.reduce((a, b) => a + b, 0) / recent.length;
  if (burn <= 0) return null;
  return Math.max(0, Math.floor(cashCents / burn));
}

// Cash and runway, as the Finance Overview computes them (the latest month-end bank balance plus what happened
// since), so Today can shout when the runway is short (founder 2026-10-09, the money batch)
export async function cashAndRunway(db) {
  const { money } = createMoney(db);
  const s = await db.oneOrNone(`select card_fee_bp as "cardFeeBp", card_fee_fixed_cents as "cardFeeFixedCents", card_fee_vat as "cardFeeVat" from finance_settings where id = 1`).catch(() => null);
  const fee = { bp: Number(s?.cardFeeBp ?? 290), fixedCents: Number(s?.cardFeeFixedCents ?? 100), vat: s?.cardFeeVat !== false };
  const last = await db.oneOrNone(`select on_date as "onDate", balance_cents as "balanceCents" from finance_bank_balances order by on_date desc limit 1`).catch(() => null);
  const rows = await money(monthList(6), fee);
  if (!last) return { cash: null, runway: null, lastMonth: rows[rows.length - 2] || null };
  const first = String(last.onDate).slice(0, 7);
  const since = rows.filter((r) => r.month > first).reduce((t, r) => t + cashFlow(r), 0);
  const cash = Number(last.balanceCents) + since;
  return { cash, runway: runwayMonths(cash, rows.map(burnOf)), lastMonth: rows[rows.length - 2] || null };
}

// what a month did to the bank: profit, money in, less loans paid down (capital is cash out but not a cost)
export const cashFlow = (r) => r.profit + r.funding - (r.loanRepaid || 0);
// what runway is measured on: the month's profit less loan capital repaid (money in is left out)
export const burnOf = (r) => r.profit - (r.loanRepaid || 0);

// income and costs by month, shared by Finance and HR (the VAT line); see createFinanceRouter for what counts
export function createMoney(db) {
  const ENTRY_COLUMNS = `id, kind, category, description, supplier, amount_cents as "amountCents", to_char(spent_on, 'YYYY-MM-DD') as "spentOn", recurring, yearly,
    end_month as "endMonth", source, bank_ref as "bankRef", note, office_id as "officeId", created_by as "createdBy", created_at as "createdAt"`;
  return { ENTRY_COLUMNS, money };
  async function money(months, fee = { bp: 290, fixedCents: 100, vat: true }) {
    const from = `${months[0]}-01`;
    const q = (sql) => db.any(sql, [from]).then((rows) => new Map(rows.map((r) => [r.month, r])));
    const [fees, subsCard, invoices, packs, kit, team, crmCommission, live] = await Promise.all([
      q(`select ${MONTH_OF("t.created_at")} as month, round(sum(coalesce(t.platform_fee_amount, 0)) * 100)::bigint as c
         from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
         where ${ONLINE_GIFT_SQL} and t.created_at >= ($1::date - interval '1 day') group by 1`),
      q(`select ${MONTH_OF("t.created_at")} as month, round(sum(coalesce(t.amount, 0)) * 100)::bigint as c, count(*)::int as n
         from transactions t join payment_intents pi on pi.id = t.payment_intent_id
         where upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
           and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED') and ${NOT_DEMO("t.church_id")} and t.created_at >= ($1::date - interval '1 day')
           and not exists (select 1 from church_subscription_invoices i where i.church_id = t.church_id and i.status = 'PAID'
                            and i.paid_method = 'CARD' and i.paid_at between t.created_at - interval '2 days' and t.created_at + interval '2 days')
         group by 1`),
      q(`select ${MONTH_OF("i.paid_at")} as month, sum(i.amount_cents)::bigint as c,
                sum(i.amount_cents) filter (where i.paid_method = 'CARD')::bigint as card, count(*) filter (where i.paid_method = 'CARD')::int as "cardN"
         from church_subscription_invoices i
         where i.status = 'PAID' and i.paid_at is not null and coalesce(i.kind, 'PLAN') in ('PLAN', 'ADDON') and ${NOT_DEMO("i.church_id")} and i.paid_at >= ($1::date - interval '1 day') group by 1`),
      q(`select ${MONTH_OF("p.paid_at")} as month, sum(p.amount_cents)::bigint as c,
                sum(p.amount_cents) filter (where p.method = 'CARD')::bigint as card, count(*) filter (where p.method = 'CARD')::int as "cardN"
         from church_message_topups p
         where p.status = 'PAID' and p.paid_at is not null and ${NOT_DEMO("p.church_id")} and p.paid_at >= ($1::date - interval '1 day') group by 1`),
      q(`select ${MONTH_OF("h.paid_at")} as month, sum(h.price_cents * h.quantity)::bigint as c, sum(h.cost_cents * h.quantity)::bigint as cost
         from sales_hardware_sales h where h.status = 'PAID' and h.paid_at is not null and h.paid_at >= ($1::date - interval '1 day') group by 1`),
      // Team pay: what each month's run costs Churpay (gross pay, plus UIF and SDL on top). A payslip-only person
      // (the founder takes payslips as CEO but earns nothing, 2026-11-24) was never paid, so is not a cost.
      q(`select to_char(r.month, 'YYYY-MM') as month, sum(i.gross_cents + i.uif_employer_cents + i.sdl_cents)::bigint as c,
                sum(i.commission_cents + i.bonus_cents + i.kit_cents)::bigint as commission
         from team_pay_runs r join team_pay_items i on i.run_id = r.id where r.status in ('APPROVED', 'PAID') and r.month >= $1::date and not exists (select 1 from team_pay_employees pe where pe.id = i.employee_id and pe.payslip_only) group by 1`)
        .catch(() => new Map()),
      // reps' commission paid in the CRM itself (not through a Team pay run), in the month it was paid
      q(`select ${MONTH_OF("s.paid_at")} as month, sum(s.commission_cents + s.bonus_cents + coalesce(s.hardware_cents, 0))::bigint as c
         from sales_commission_statements s where s.paid_at >= ($1::date - interval '1 day') and coalesce(s.note, '') not like 'Paid in the % team pay run' group by 1`)
        .catch(() => new Map()),
      q(`select ${MONTH_OF("t.created_at")} as month, count(distinct t.church_id)::int as live
         from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
         where ${ONLINE_GIFT_SQL} and t.created_at >= ($1::date - interval '1 day') group by 1`),
    ]);
    // every entry: a monthly cost started before these months still counts in them
    const entries = await db.any(`select ${ENTRY_COLUMNS} from finance_entries order by spent_on desc`);
    // staff expense claims, once approved, in the month the money was spent (HR › Claims)
    const claims = await db.any(
      `select to_char(spent_on, 'YYYY-MM') as month, category, sum(amount_cents)::bigint as c from team_expense_claims
       where status in ('APPROVED', 'PAID') and spent_on >= $1::date group by 1, 2`, [from]).catch(() => []);
    // loans: the money is in on the day it came (a loan paid straight to a seller is also the purchase, a cost on the
    // same day); each repayment's interest is a cost and its capital is cash out (founder 2026-10-15)
    await catchUpLoans(db).catch((err) => console.error("[finance] loan catch-up", err?.message || err));
    const [loans, loanPays] = await Promise.all([
      db.any(`select principal_cents as "principalCents", to_char(received_on, 'YYYY-MM') as month, paid_to as "paidTo", cost_category as "costCategory" from finance_loans`).catch(() => []),
      db.any(`select to_char(paid_on, 'YYYY-MM') as month, sum(interest_cents)::bigint as interest, sum(capital_cents)::bigint as capital
              from finance_loan_payments where paid_on >= $1::date group by 1`, [from]).catch(() => []),
    ]);
    const n = (map, m, k = "c") => Number(map.get(m)?.[k] || 0);
    const replaced = bankReplaces(entries);
    return months.map((m) => {
      const income = { fees: n(fees, m), subscriptions: n(subsCard, m) + n(invoices, m), packs: n(packs, m), kit: n(kit, m) };
      income.total = income.fees + income.subscriptions + income.packs + income.kit;
      const byCategory = {}; let funding = 0;
      for (const e of entries) {
        if (!entryMonths(e, [m]).length || replaced(e, m)) continue; // a repeating cost that came through as its own line counts once
        if (e.kind === "FUNDING") { funding += Number(e.amountCents); continue; }
        byCategory[e.category] = (byCategory[e.category] || 0) + Number(e.amountCents);
      }
      for (const c of claims) if (c.month === m) byCategory[c.category] = (byCategory[c.category] || 0) + Number(c.c);
      let loanRepaid = 0;
      for (const l of loans) {
        if (l.month !== m) continue;
        funding += Number(l.principalCents);
        if (l.paidTo === "SUPPLIER" && l.costCategory) byCategory[l.costCategory] = (byCategory[l.costCategory] || 0) + Number(l.principalCents);
      }
      for (const p of loanPays) {
        if (p.month !== m) continue;
        if (Number(p.interest)) byCategory.LOAN_INTEREST = (byCategory.LOAN_INTEREST || 0) + Number(p.interest);
        loanRepaid += Number(p.capital);
      }
      // Paystack's fee on money churches pay Churpay by card (subscriptions, message packs); Churpay does not store it,
      // so it is the rate in Finance settings: 2.9% + R1, plus VAT (Churpay is not VAT-registered, so it cannot claim it)
      const cardCents = n(subsCard, m) + n(invoices, m, "card") + n(packs, m, "card");
      const cardCount = n(subsCard, m, "n") + n(invoices, m, "cardN") + n(packs, m, "cardN");
      const cardFees = cardCount ? Math.round((cardCents * fee.bp / 10000 + cardCount * fee.fixedCents) * (fee.vat ? 1.15 : 1)) : 0;
      const costs = { team: n(team, m), crmCommission: n(crmCommission, m), kitStock: n(kit, m, "cost"), cardFees, byCategory };
      costs.total = costs.team + costs.crmCommission + costs.kitStock + costs.cardFees + Object.values(byCategory).reduce((a, b) => a + b, 0);
      return { month: m, income, costs, profit: income.total - costs.total, funding, loanRepaid, liveChurches: n(live, m, "live") };
    });
  }}

export function createFinanceRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const requireFinanceRead = requireSuperRole("OWNER", "ACCOUNTANT"); // the accountant reads Finance; only the owner changes it
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();
  const { ENTRY_COLUMNS, money } = createMoney(db);



  // ---- investor measures (founder 2026-10-07: "yes do please"): what investors ask first. Paying = a church whose current
  // plan is ACTIVE and paid; recurring income = those plans a month (annual ÷ 12) plus last month's giving fees; lost =
  // a paying church whose plan was cancelled or suspended; cost to win a church = reps' pay, commission and marketing
  // over the churches that paid their first plan, over three months. Demo and switched-off churches are left out.
  const LIVE_CHURCH = `coalesce(c.active, true) and coalesce(c.is_demo, false) = false`;
  async function measures(rows) {
    const months = rows.map((r) => r.month);
    const from = `${months[0]}-01`;
    const [plans, firsts, lost, salesTeam] = await Promise.all([
      db.any(`with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
              select upper(s.status) as status, upper(s.plan_code) as plan, coalesce(s.price_cents, 0)::bigint as price
              from latest s join churches c on c.id = s.church_id where ${LIVE_CHURCH}`),
      db.any(`with firsts as (
                select x.church_id, min(x.at) as at from (
                  select i.church_id, i.paid_at as at from church_subscription_invoices i where i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at is not null
                  union all
                  select t.church_id, t.created_at from transactions t join payment_intents pi on pi.id = t.payment_intent_id
                  where upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
                    and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
                ) x join churches c on c.id = x.church_id where ${LIVE_CHURCH} group by x.church_id)
              select ${MONTH_OF("at")} as month, count(*)::int as n from firsts where at >= $1::date group by 1`, [from]),
      db.any(`with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
              select ${MONTH_OF("coalesce(s.canceled_at, s.suspended_at)")} as month, count(*)::int as n
              from latest s join churches c on c.id = s.church_id
              where upper(s.status) in ('CANCELED', 'CANCELLED', 'SUSPENDED') and coalesce(s.canceled_at, s.suspended_at) >= $1::date and ${LIVE_CHURCH}
                and exists (select 1 from church_subscription_invoices i where i.church_id = s.church_id and i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN')
              group by 1`, [from]),
      db.any(`select to_char(r.month, 'YYYY-MM') as month, sum(i.gross_cents + i.uif_employer_cents + i.sdl_cents)::bigint as c
              from team_pay_runs r join team_pay_items i on i.run_id = r.id
              where r.status in ('APPROVED', 'PAID') and i.rep_email is not null and r.month >= $1::date and not exists (select 1 from team_pay_employees pe where pe.id = i.employee_id and pe.payslip_only) group by 1`, [from]).catch(() => []),
    ]);
    const byMonth = (list) => new Map(list.map((r) => [r.month, Number(r.n ?? r.c ?? 0)]));
    const newPaying = byMonth(firsts), lostPaying = byMonth(lost), repPay = byMonth(salesTeam);
    // a plan with no price of its own pays the list price (church-subscriptions.js PLAN_CONFIG)
    const LIST = PLAN_PRICE_CENTS;
    plans.forEach((p) => { if (!(Number(p.price) > 0)) p.price = LIST[p.plan] || 0; });
    const monthly = (p) => (/ANNUAL/.test(p.plan) ? Math.round(p.price / 12) : Number(p.price));
    const paying = plans.filter((p) => p.status === "ACTIVE" && Number(p.price) > 0);
    const subscriptionMrr = paying.reduce((a, p) => a + monthly(p), 0);
    const full = rows.slice(0, -1); // whole months only; the month in progress is left out
    const last = full[full.length - 1] || rows[rows.length - 1];
    const before = full[full.length - 2] || null;
    const series = rows.map((r) => {
      const sales = Number(repPay.get(r.month) || 0) + Number(r.costs.crmCommission || 0) + Number(r.costs.byCategory.MARKETING || 0);
      return { month: r.month, income: r.income.total, newPaying: newPaying.get(r.month) || 0, lostPaying: lostPaying.get(r.month) || 0, liveChurches: r.liveChurches, salesCost: sales };
    });
    const last3 = series.slice(-4, -1);
    const won3 = last3.reduce((a, r) => a + r.newPaying, 0), sales3 = last3.reduce((a, r) => a + r.salesCost, 0);
    const perChurch = paying.length ? Math.round(last.income.total / paying.length) : null;
    const cac = won3 ? Math.round(sales3 / won3) : null;
    const lostLast = series.length >= 2 ? series[series.length - 2].lostPaying : 0;
    const gross = last.income.total ? Math.round(((last.income.total - last.costs.cardFees - last.costs.kitStock) / last.income.total) * 100) : null;
    return {
      month: last.month,
      payingChurches: paying.length,
      trialChurches: plans.filter((p) => p.status === "TRIALING").length,
      subscriptionMrrCents: subscriptionMrr,
      feesLastMonthCents: last.income.fees,
      runRateCents: subscriptionMrr + last.income.fees + last.income.packs,
      arrCents: (subscriptionMrr + last.income.fees + last.income.packs) * 12,
      incomeGrowthPct: before && before.income.total ? Math.round(((last.income.total - before.income.total) / before.income.total) * 100) : null,
      incomePerPayingChurchCents: perChurch,
      lostLastMonth: lostLast,
      churnPct: paying.length + lostLast ? Math.round((lostLast / (paying.length + lostLast)) * 1000) / 10 : null,
      costToWinCents: cac,
      paybackMonths: cac != null && perChurch ? Math.round((cac / perChurch) * 10) / 10 : null,
      grossMarginPct: gross,
      series,
    };
  }

  const settings = () => db.oneOrNone(`select plan_path as "planPath", plan_rate as "planRate", card_fee_bp as "cardFeeBp",
    card_fee_fixed_cents as "cardFeeFixedCents", card_fee_vat as "cardFeeVat" from finance_settings where id = 1`);
  const feeOf = (s) => ({ bp: Number(s?.cardFeeBp ?? 290), fixedCents: Number(s?.cardFeeFixedCents ?? 100), vat: s?.cardFeeVat !== false });
  const monthOfDate = (d) => String(d instanceof Date ? d.toISOString() : d).slice(0, 7);
  // money owed to Churpay: invoices issued and not paid or voided, oldest first
  const debtors = () => db.any(
    `select i.id, i.invoice_number as "invoiceNumber", i.kind, i.amount_cents as "amountCents", i.issued_at as "issuedAt", i.due_at as "dueAt",
            c.name as "churchName", greatest(0, (current_date - (i.due_at at time zone '${TZ}')::date))::int as "daysOverdue", i.emailed_at as "emailedAt"
     from church_subscription_invoices i join churches c on c.id = i.church_id
     where i.status = 'ISSUED' and i.voided_at is null and coalesce(c.is_demo, false) = false
     order by i.due_at nulls last, i.issued_at`);

  // ---- loans register (founder 2026-10-15: 'yes build loan register') -------------------------------------------------
  async function loanList() {
    const [loans, payments, assets] = await Promise.all([
      db.any(`select ${LOAN_COLUMNS} from finance_loans l order by (l.status = 'ACTIVE') desc, l.received_on desc`),
      db.any(`select ${PAYMENT_COLUMNS} from finance_loan_payments p order by p.paid_on, p.created_at`),
      db.any(`select id, name, loan_id as "loanId" from company_assets where loan_id is not null order by name`).catch(() => []),
    ]);
    const today = todayInSa();
    return loans.map((l) => {
      const own = payments.filter((p) => p.loanId === l.id);
      return { ...l, ...loanSummary(l, own, today), payments: own.slice().reverse(), assets: assets.filter((a) => a.loanId === l.id) };
    });
  }
  // what is owed in total and taken a month, for the Overview, the investor pack and the Board
  async function loansOwed() {
    const list = await loanList().catch(() => []);
    const active = list.filter((l) => l.status === "ACTIVE");
    return { count: active.length, balanceCents: active.reduce((t, l) => t + l.balanceCents, 0), monthlyCents: active.reduce((t, l) => t + (l.instalmentCents || 0), 0) };
  }
  function readLoan(b) {
    const lender = text(b.lender, 120); if (!lender) throw failure(400, "Write who lent the money.");
    const principal = cents(b.principalCents); if (!(principal > 0)) throw failure(400, "Write how much was borrowed.");
    const rate = b.rateBp == null || b.rateBp === "" ? 0 : Math.round(Number(b.rateBp));
    if (!Number.isFinite(rate) || rate < 0 || rate > 10000) throw failure(400, "Write the yearly interest as a percentage, like 11,5.");
    const term = b.termMonths == null || b.termMonths === "" ? null : Math.round(Number(b.termMonths));
    if (term != null && !(term >= 1 && term <= 600)) throw failure(400, "Write the term in months, like 24.");
    let inst = b.instalmentCents == null || b.instalmentCents === "" ? null : cents(b.instalmentCents);
    if (inst != null && !(inst > 0)) throw failure(400, "Write the monthly repayment as an amount.");
    if (inst == null && term) inst = instalmentFor({ principalCents: principal, rateBp: rate, termMonths: term });
    if (!isDate(b.receivedOn)) throw failure(400, "Choose the date the loan was taken.");
    const first = isDate(b.firstPaymentOn) ? b.firstPaymentOn : null;
    if (first && first < b.receivedOn) throw failure(400, "The first repayment cannot be before the loan.");
    const paidTo = b.paidTo === "SUPPLIER" ? "SUPPLIER" : "CHURPAY";
    const costCategory = paidTo === "SUPPLIER" && Object.prototype.hasOwnProperty.call(FINANCE_COST_CATEGORIES, b.costCategory) ? b.costCategory : null;
    const autoPay = b.autoPay !== false;
    if (autoPay && (!first || !inst)) throw failure(400, "A debit order needs the first repayment date and the monthly repayment (or the term).");
    return [lender, text(b.purpose, 200) || null, principal, rate, term, inst, b.receivedOn, first, paidTo, costCategory, autoPay, text(b.note, 500) || null];
  }

  router.get("/finance/loans", requireFinanceRead, wrap(async (req, res) => {
    await catchUpLoans(db, { force: true });
    const loans = await loanList();
    res.json({ loans, categories: FINANCE_COST_CATEGORIES });
  }));
  router.post("/finance/loans", requireOwner, wrap(async (req, res) => {
    const v = readLoan(req.body || {});
    const row = await db.one(
      `insert into finance_loans (lender, purpose, principal_cents, rate_bp, term_months, instalment_cents, received_on, first_payment_on, paid_to, cost_category, auto_pay, note, created_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) returning id`, [...v, actor(req)]);
    await catchUpLoans(db, { force: true });
    res.status(201).json({ id: row.id });
  }));
  router.patch("/finance/loans/:id", requireOwner, wrap(async (req, res) => {
    const v = readLoan(req.body || {});
    const row = await db.oneOrNone(
      `update finance_loans set lender=$1, purpose=$2, principal_cents=$3, rate_bp=$4, term_months=$5, instalment_cents=$6, received_on=$7, first_payment_on=$8,
         paid_to=$9, cost_category=$10, auto_pay=$11, note=$12, status = 'ACTIVE', updated_at=now() where id=$13 returning id`, [...v, uuid(req.params.id)]);
    if (!row) throw failure(404, "That loan was not found.");
    await catchUpLoans(db, { force: true });
    res.json({ ok: true });
  }));
  router.delete("/finance/loans/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from finance_loans where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That loan was not found.");
    res.json({ ok: true });
  }));
  // a repayment: this month's interest first, the rest pays the loan down (an amount more than is owed is refused)
  router.post("/finance/loans/:id/payments", requireOwner, wrap(async (req, res) => {
    const b = req.body || {};
    const loan = await db.oneOrNone(`select ${LOAN_COLUMNS} from finance_loans l where l.id = $1`, [uuid(req.params.id)]);
    if (!loan) throw failure(404, "That loan was not found.");
    if (!isDate(b.paidOn)) throw failure(400, "Choose the date it was paid.");
    const amount = cents(b.amountCents); if (!(amount > 0)) throw failure(400, "Write the amount paid.");
    const payments = await db.any(`select ${PAYMENT_COLUMNS} from finance_loan_payments p where p.loan_id = $1`, [loan.id]);
    const owed = Number(loan.principalCents) - payments.filter((p) => p.paidOn <= b.paidOn).reduce((t, p) => t + Number(p.capitalCents), 0);
    // on a debit order the month's interest is already in the debit order: a payment typed in is an extra one, all capital
    let split = loan.autoPay ? { interestCents: 0, capitalCents: Math.min(amount, Math.max(0, owed)), extraCents: Math.max(0, amount - Math.max(0, owed)) } : splitPayment(owed, loan.rateBp, amount);
    if (b.interestCents != null && b.interestCents !== "") {
      const interest = cents(b.interestCents);
      if (!(interest >= 0) || interest > amount) throw failure(400, "The interest cannot be more than the payment.");
      split = { interestCents: interest, capitalCents: amount - interest, extraCents: Math.max(0, amount - interest - owed) };
    }
    const randText = (c) => `R ${Math.floor(c / 100).toString().replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${String(c % 100).padStart(2, "0")}`;
    if (split.extraCents > 0) throw failure(400, `That is more than is owed: ${randText(Math.max(0, owed))} is left${loan.autoPay ? "" : ", plus this month's interest"}.`);
    await db.none(
      `insert into finance_loan_payments (loan_id, paid_on, amount_cents, interest_cents, capital_cents, source, note, created_by) values ($1,$2,$3,$4,$5,'MANUAL',$6,$7)`,
      [loan.id, b.paidOn, amount, split.interestCents, split.capitalCents, text(b.note, 300) || null, actor(req)]);
    if (owed - split.capitalCents <= 0) await db.none(`update finance_loans set status = 'PAID_OFF', updated_at = now() where id = $1`, [loan.id]);
    res.status(201).json({ ok: true, ...split });
  }));
  router.delete("/finance/loans/:loanId/payments/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from finance_loan_payments where id = $1 and loan_id = $2 returning id`, [uuid(req.params.id), uuid(req.params.loanId)]);
    if (!row) throw failure(404, "That payment was not found.");
    await db.none(`update finance_loans set status = 'ACTIVE', updated_at = now() where id = $1`, [req.params.loanId]);
    res.json({ ok: true });
  }));

  // the plan as a portal page (Company › CP Bank plan): the page content, or the whole document with ?print=1
  router.get("/finance/cp-bank-plan", requireOwner, (req, res) => res.json(planResponse(CP_BANK_PLAN, req)));

  router.get(
    "/finance",
    requireFinanceRead,
    wrap(async (req, res) => {
      const count = Math.min(Math.max(Number(req.query.months) || 12, 3), 24);
      const months = monthList(count);
      const s = await settings();
      const [rows, entries, balances, owed, trials] = await Promise.all([
        money(months, feeOf(s)),
        // every entry (the Costs page sorts them into months, founder 2026-11-18); a bank line also carries a tidy name
        db.any(`select ${ENTRY_COLUMNS} from finance_entries order by spent_on desc, created_at desc limit 5000`)
          .then((list) => { const replaced = bankReplaces(list); const now = months[months.length - 1];
            return list.map((e) => (e.source === "BANK" ? { ...e, name: tidyBankName(e.description, e.kind === "FUNDING" ? "Money in" : e.category === "BANK" ? "Bank fee" : FINANCE_COST_CATEGORIES[e.category] || "Bank line") }
              : replaced(e, now) ? { ...e, replacedThisMonth: true } : e)); }),
        db.any(`select id, on_date as "onDate", balance_cents as "balanceCents", note from finance_bank_balances order by on_date`),
        debtors(),
        // services still on a free trial (founder 2026-10-09): a deadline each, so Today says when one is about to start costing
        db.any(`select id, substr(title, length('Free trial ends: ') + 1) as "description", to_char(due_on, 'YYYY-MM-DD') as "endsOn", note
                  from company_deadlines where title like 'Free trial ends: %' and done_at is null order by due_on`).catch(() => []),
      ]);
      // cash: the latest month-end bank balance, plus every month's profit and money in since; each balance is also
      // checked against the one before it (balance before + what happened in between = what the bank should say)
      let cash = null; const checks = [];
      if (balances.length) {
        const first = monthOfDate(balances[0].onDate);
        const span = monthList(36).filter((m) => m > first);
        const flows = new Map((span.length ? await money(span, feeOf(s)) : []).map((r) => [r.month, cashFlow(r)]));
        const between = (a, b) => [...flows.keys()].filter((m) => m > a && m <= b).reduce((t, m) => t + flows.get(m), 0);
        for (let i = 1; i < balances.length; i += 1) {
          const prevB = balances[i - 1], b = balances[i];
          const expected = Number(prevB.balanceCents) + between(monthOfDate(prevB.onDate), monthOfDate(b.onDate));
          checks.push({ id: b.id, onDate: b.onDate, balanceCents: Number(b.balanceCents), expectedCents: expected, differenceCents: Number(b.balanceCents) - expected, note: b.note });
        }
        const last = balances[balances.length - 1];
        cash = Number(last.balanceCents) + between(monthOfDate(last.onDate), "9999-12");
      }
      const plan = PLAN.plans[`${s?.planPath || "P"}${s?.planRate || "10"}`] || PLAN.plans.P10;
      // what is given away (founder 2026-10-09): paying plans on a cut or zero price, or still in free months, with the
      // rep who gave it; and what was lost: paying churches that stopped in the last 12 months
      const LIST = PLAN_PRICE_CENTS;
      const given = await db.any(
        `select c.name as "churchName", s.plan_code as "planCode", s.price_cents as "priceCents", s.trial_ends_at as "freeUntil", s.price_override_ends_at as "priceUntil",
                (select lower(l.owner_email) from sales_leads l where l.church_id = c.id and l.owner_email is not null order by (l.stage = 'WON') desc, l.updated_at desc limit 1) as "repEmail"
         from church_subscriptions s join churches c on c.id = s.church_id
         where coalesce(c.is_demo, false) = false and upper(s.status) in ('ACTIVE', 'TRIALING') and s.plan_code ~ '^(GROWTH|CHURCH_PLUS)'
           and (coalesce(s.trial_ends_at, now() - interval '1 day') > now() or (s.price_cents is not null and s.price_cents < ($1::jsonb->>s.plan_code)::int))`, [JSON.stringify(LIST)]
      ).catch(() => []);
      const givenAway = given.map((g) => {
        const list = LIST[g.planCode] || 0, annual = /ANNUAL/.test(g.planCode);
        const free = g.freeUntil && new Date(g.freeUntil) > new Date();
        const perMonth = Math.round((free ? list : Math.max(0, list - Number(g.priceCents || 0))) / (annual ? 12 : 1));
        return { ...g, perMonthCents: perMonth, why: free ? "Free months" : "Cut price", until: free ? g.freeUntil : g.priceUntil };
      });
      const lost = await db.one(
        `with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
         select count(*)::int as n, coalesce(sum(case when s.plan_code like '%ANNUAL' then coalesce(nullif(s.price_cents, 0), ($2::jsonb->>s.plan_code)::int) / 12
                                                  else coalesce(nullif(s.price_cents, 0), ($2::jsonb->>s.plan_code)::int) end), 0)::bigint as "perMonthCents"
         from latest s join churches c on c.id = s.church_id
         where coalesce(c.is_demo, false) = false and upper(s.status) in ('CANCELED', 'CANCELLED', 'SUSPENDED') and coalesce(s.canceled_at, s.suspended_at) >= $1::date
           and exists (select 1 from church_subscription_invoices i where i.church_id = s.church_id and i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN')`,
        [`${months[0]}-01`, JSON.stringify(LIST)]).catch(() => ({ n: 0, perMonthCents: 0 }));
      // what Finance notices by itself (founder 2026-11-17): costs to look at, and cash at each month end ahead
      const [recent, doneRows, activeLoans] = await Promise.all([
        db.any(`select ${ENTRY_COLUMNS} from finance_entries where recurring or spent_on >= (current_date - interval '8 months') order by spent_on desc, created_at desc`),
        db.any(`select key from finance_notices_done`).catch(() => []),
        loanList().then((list) => list.filter((l) => l.status === "ACTIVE")).catch(() => []),
      ]);
      const notices = noticeCosts(recent, todayInSa(), new Set(doneRows.map((r) => r.key)));
      const ahead = cashAhead({ rows, entries: recent, loans: activeLoans, cash, entryMonths });
      res.json({
        notices, ahead,
        givenAway, givenAwayPerMonthCents: givenAway.reduce((t, g) => t + g.perMonthCents, 0), lost,
        paystackCheck: await paystackCheckSummary(db),
        settings: s, months: rows, entries, trials, cash, balances, checks, debtors: owed, measures: await measures(rows),
        owedCents: owed.reduce((a, d) => a + Number(d.amountCents || 0), 0),
        runway: cash == null ? null : runwayMonths(cash, rows.map(burnOf)),
        loans: await loansOwed(),
        categories: FINANCE_COST_CATEGORIES, fundingCategories: FINANCE_FUNDING_CATEGORIES,
        plan: { source: PLAN.source, paths: PLAN.paths, rates: PLAN.rates, path: s?.planPath || "P", rate: s?.planRate || "10", ...plan },
        scenarios: PLAN.rates.map((r) => ({ rate: r, low: PLAN.plans[`${s?.planPath || "P"}${r}`].low, firstProfit: PLAN.plans[`${s?.planPath || "P"}${r}`].firstProfit })),
      });
    })
  );

  // ---- by office (founder 2026-10-07: running several offices): the last 12 months for each office. Income: the churches
  // in the office's province (a church in no office's province counts for head office). Costs: the office's people (Team
  // pay), their expense claims and the costs given that office. Card fees, kit stock and CRM-paid commission stay
  // company-wide.
  router.get(
    "/finance/offices",
    requireFinanceRead,
    wrap(async (req, res) => {
      const months = monthList(12);
      const from = `${months[0]}-01`;
      const offices = await db.any(`select id, name, city, province, kind, opened_on as "openedOn", closed_on as "closedOn" from company_offices order by (kind = 'HQ') desc, name`);
      const hq = offices.find((o) => o.kind === "HQ") || offices[0];
      const byProvince = new Map(offices.filter((o) => o.province).map((o) => [String(o.province).trim().toLowerCase(), o.id]));
      const officeOf = (province, fallback = hq?.id) => byProvince.get(String(province || "").trim().toLowerCase()) || fallback;
      const [churchIncome, teamCost, claims, people, entries] = await Promise.all([
        db.any(
          `with inc as (
             select t.church_id, round(sum(coalesce(t.platform_fee_amount, 0)) * 100)::bigint as c
             from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
             where ${ONLINE_GIFT_SQL} and t.created_at >= $1::date group by 1
             union all
             select i.church_id, sum(i.amount_cents)::bigint from church_subscription_invoices i
             where i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at >= $1::date group by 1
             union all
             select p.church_id, sum(p.amount_cents)::bigint from church_message_topups p where p.status = 'PAID' and p.paid_at >= $1::date group by 1
             union all
             select l.church_id, sum(h.price_cents * h.quantity)::bigint from sales_hardware_sales h join sales_leads l on l.id = h.lead_id
             where h.status = 'PAID' and h.paid_at >= $1::date and l.church_id is not null group by 1)
           select c.province, sum(inc.c)::bigint as c from inc join churches c on c.id = inc.church_id
           where coalesce(c.is_demo, false) = false group by 1`, [from]),
        db.any(`select e.office_id as "officeId", sum(i.gross_cents + i.uif_employer_cents + i.sdl_cents)::bigint as c
                from team_pay_runs r join team_pay_items i on i.run_id = r.id left join team_pay_employees e on e.id = i.employee_id
                where r.status in ('APPROVED', 'PAID') and r.month >= $1::date and coalesce(e.payslip_only, false) = false group by 1`, [from]).catch(() => []),
        db.any(`select e.office_id as "officeId", sum(x.amount_cents)::bigint as c from team_expense_claims x left join team_pay_employees e on e.id = x.employee_id
                where x.status in ('APPROVED', 'PAID') and x.spent_on >= $1::date group by 1`, [from]).catch(() => []),
        db.any(`select office_id as "officeId", count(*)::int as n from team_pay_employees where status = 'ACTIVE' group by 1`).catch(() => []),
        db.any(`select ${ENTRY_COLUMNS} from finance_entries where kind = 'COST'`),
      ]);
      const out = new Map(offices.map((o) => [o.id, { ...o, people: 0, incomeCents: 0, costsCents: 0 }]));
      const addTo = (id, key, v) => { const o = out.get(id || hq?.id); if (o) o[key] += Number(v || 0); };
      churchIncome.forEach((r) => addTo(officeOf(r.province), "incomeCents", r.c));
      teamCost.forEach((r) => addTo(r.officeId, "costsCents", r.c));
      claims.forEach((r) => addTo(r.officeId, "costsCents", r.c));
      people.forEach((r) => addTo(r.officeId, "people", r.n));
      const replaced = bankReplaces(entries);
      entries.forEach((e) => addTo(e.officeId, "costsCents", entryMonths(e, months).filter((m) => !replaced(e, m)).length * Number(e.amountCents)));
      const rows = await money(months, feeOf(await settings()));
      const companyWide = rows.reduce((a, r) => a + r.costs.cardFees + r.costs.kitStock + r.costs.crmCommission, 0);
      res.json({ from: months[0], to: months[months.length - 1], offices: [...out.values()].map((o) => ({ ...o, profitCents: o.incomeCents - o.costsCents })), companyWideCostsCents: companyWide });
    })
  );

  router.patch(
    "/finance/settings",
    requireOwner,
    wrap(async (req, res) => {
      const b = req.body || {};
      const cur = (await settings()) || {};
      const path = ["S", "F", "P"].includes(b.planPath) ? b.planPath : cur.planPath || "P";
      const rate = ["10", "7", "4", "2"].includes(String(b.planRate)) ? String(b.planRate) : cur.planRate || "10";
      const bp = b.cardFeeBp == null ? cur.cardFeeBp ?? 290 : Math.round(Number(b.cardFeeBp));
      const fixed = b.cardFeeFixedCents == null ? cur.cardFeeFixedCents ?? 100 : Math.round(Number(b.cardFeeFixedCents));
      if (!(bp >= 0 && bp <= 1000) || !(fixed >= 0 && fixed <= 1000)) throw failure(400, "The card fee looks wrong: use a rate up to 10% and a fixed fee up to R10.");
      const vat = typeof b.cardFeeVat === "boolean" ? b.cardFeeVat : cur.cardFeeVat !== false;
      await db.none(
        `insert into finance_settings (id, plan_path, plan_rate, card_fee_bp, card_fee_fixed_cents, card_fee_vat, updated_by) values (1, $1, $2, $3, $4, $5, $6)
         on conflict (id) do update set plan_path = $1, plan_rate = $2, card_fee_bp = $3, card_fee_fixed_cents = $4, card_fee_vat = $5, updated_by = $6, updated_at = now()`,
        [path, rate, bp, fixed, vat, actor(req)]);
      res.json({ settings: await settings() });
    })
  );

  // what the bank statement said at the end of a day (best: the last day of a month)
  router.post(
    "/finance/bank-balances",
    requireOwner,
    wrap(async (req, res) => {
      const b = req.body || {};
      const amount = cents(b.balanceCents);
      if (!Number.isFinite(amount)) throw failure(400, "Write the balance as an amount.");
      if (!isDate(b.onDate)) throw failure(400, "Choose the date of the balance.");
      const row = await db.one(
        `insert into finance_bank_balances (on_date, balance_cents, note, created_by) values ($1, $2, nullif($3,''), $4)
         on conflict (on_date) do update set balance_cents = $2, note = nullif($3,''), created_by = $4 returning id`,
        [b.onDate, amount, text(b.note, 200), actor(req)]);
      res.status(201).json({ id: row.id });
    })
  );
  router.delete(
    "/finance/bank-balances/:id",
    requireOwner,
    wrap(async (req, res) => {
      const row = await db.oneOrNone(`delete from finance_bank_balances where id = $1 returning id`, [uuid(req.params.id)]);
      if (!row) throw failure(404, "That balance was not found.");
      res.json({ ok: true });
    })
  );

  function readEntry(b) {
    const kind = b.kind === "FUNDING" ? "FUNDING" : "COST";
    const cats = kind === "FUNDING" ? FINANCE_FUNDING_CATEGORIES : FINANCE_COST_CATEGORIES;
    const category = Object.prototype.hasOwnProperty.call(cats, b.category) ? b.category : kind === "FUNDING" ? "OWNER" : "OTHER";
    const amount = cents(b.amountCents);
    if (!Number.isFinite(amount) || amount <= 0) throw failure(400, "Write the amount, more than R0.");
    const description = text(b.description, 200);
    if (!description) throw failure(400, "Say what it was for.");
    if (!isDate(b.spentOn)) throw failure(400, "Choose the date.");
    const recurring = kind === "COST" && b.recurring === true;
    return [kind, category, description, text(b.supplier, 120) || null, amount, b.spentOn, recurring,
      recurring && /^\d{4}-\d{2}$/.test(String(b.endMonth || "")) ? `${b.endMonth}-01` : null, text(b.note, 300) || null, recurring && b.yearly === true,
      /^[0-9a-f-]{36}$/i.test(String(b.officeId || "")) ? b.officeId : null];
  }
  router.post(
    "/finance/entries",
    requireOwner,
    wrap(async (req, res) => {
      const v = readEntry(req.body || {});
      const row = await db.one(
        `insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, yearly, office_id, source, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'MANUAL',$12) returning ${ENTRY_COLUMNS}`, [...v, actor(req)]);
      res.status(201).json({ entry: row });
    })
  );
  router.patch(
    "/finance/entries/:id",
    requireOwner,
    wrap(async (req, res) => {
      const v = readEntry(req.body || {});
      const row = await db.oneOrNone(
        `update finance_entries set kind=$1, category=$2, description=$3, supplier=$4, amount_cents=$5, spent_on=$6, recurring=$7, end_month=$8, note=$9, yearly=$10, office_id=$11, updated_at=now()
         where id=$12 returning ${ENTRY_COLUMNS}`, [...v, uuid(req.params.id)]);
      if (!row) throw failure(404, "That entry was not found.");
      res.json({ entry: row });
    })
  );
  router.delete(
    "/finance/entries/:id",
    requireOwner,
    wrap(async (req, res) => {
      const row = await db.oneOrNone(`delete from finance_entries where id = $1 returning id`, [uuid(req.params.id)]);
      if (!row) throw failure(404, "That entry was not found.");
      res.json({ ok: true });
    })
  );
  // "Our subscriptions": several repeating costs in one go
  router.post(
    "/finance/entries/bulk",
    requireOwner,
    wrap(async (req, res) => {
      const items = Array.isArray(req.body?.entries) ? req.body.entries.slice(0, 40) : [];
      if (!items.length) throw failure(400, "Fill in at least one amount.");
      // a service on a free trial costs nothing yet: a deadline for the day it ends (Today warns three days before), and
      // if the price after is known, a repeating cost that starts that day
      const trials = items.filter((b) => b.trial === true).map((b) => {
        const description = text(b.description, 200);
        if (!description) throw failure(400, "Say what it was for.");
        if (!isDate(b.trialEndsOn)) throw failure(400, `Choose the day the free trial of ${description} ends.`);
        const amount = cents(b.amountCents);
        return { description, endsOn: b.trialEndsOn, amount: Number.isFinite(amount) && amount > 0 ? amount : 0, yearly: b.yearly === true,
          entry: Number.isFinite(amount) && amount > 0 ? readEntry({ ...b, kind: "COST", spentOn: b.trialEndsOn, recurring: true, note: "After the free trial" }) : null };
      });
      const values = items.filter((b) => b.trial !== true).map((b) => readEntry({ ...b, kind: "COST" }));
      await db.tx(async (t) => {
        for (const v of values) {
          await t.none(`insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, yearly, office_id, source, created_by)
                        values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'MANUAL',$12)`, [...v, actor(req)]);
        }
        for (const tr of trials) {
          await t.none(`delete from company_deadlines where title = $1 and done_at is null`, [`Free trial ends: ${tr.description}`]);
          await t.none(`insert into company_deadlines (title, kind, due_on, repeat, remind_days, note) values ($1, 'RENEWAL', $2, 'NONE', 3, $3)`,
            [`Free trial ends: ${tr.description}`, tr.endsOn, tr.amount ? `Then R${(tr.amount / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ${tr.yearly ? "a year" : "a month"} unless cancelled` : "Decide: pay or cancel"]);
          if (tr.entry) await t.none(`insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, yearly, office_id, source, created_by)
                        values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'MANUAL',$12)`, [...tr.entry, actor(req)]);
        }
      });
      res.status(201).json({ added: values.length + trials.length, trials: trials.length });
    })
  );
  // the bank sent a PDF (founder 2026-10-09): read it with the same parser the church portal uses for PDF statements
  // and hand back plain lines (date, description, cents; money out negative) for the import preview
  router.post(
    "/finance/import/pdf",
    requireOwner,
    wrap(async (req, res) => {
      const raw = String(req.body?.fileBase64 || "").replace(/^data:[^;]+;base64,/, "").trim();
      if (!raw) throw failure(400, "Choose the PDF statement.");
      const buffer = Buffer.from(raw, "base64");
      if (!buffer.length) throw failure(400, "That file is empty.");
      if (buffer.length > 12 * 1024 * 1024) throw failure(413, "That PDF is too large. Use a file under 12 MB.");
      const { extractStatementPdfText, parseStatementPdfText } = await import("./routes.payments.js");
      const pdf = await extractStatementPdfText(buffer).catch(() => null);
      const textOut = String(pdf?.text || "").trim();
      if (!textOut) throw failure(400, "We could not read text from this PDF. Ask the bank for the text PDF statement, or export CSV from online banking.");
      const parsed = parseStatementPdfText(textOut);
      const lines = (parsed.rows || []).map((r) => ({
        date: String(r.date).slice(0, 10),
        description: String(r.description || "Bank line").slice(0, 200),
        cents: Math.round((Number(r.incomeAmount || 0) - Number(r.expenseAmount || 0)) * 100),
        balanceCents: r.balance == null ? null : Math.round(Number(r.balance) * 100),
      })).filter((l) => l.cents);
      if (!lines.length) throw failure(400, "No dated lines with an amount were found in this PDF. Try the bank's detailed statement or its CSV export.");
      res.json({ lines, pages: Number(pdf.pages || 0), skipped: parsed.skipped || {} });
    })
  );
  // ---- Books (founder 2026-11-18: 'what sage has does owner finances has…' → 'Yes, build it'): Finance's own months as
  // a ledger with account codes, a trial balance and a balance sheet (src/finance-books.js). Read only: the owner and
  // the accountant. The books start at the first month-end bank balance; ?from and ?to are months (YYYY-MM).
  const MONTH = /^\d{4}-(0[1-9]|1[0-2])$/;
  async function books(query) {
    const balances = await db.any(`select to_char(on_date, 'YYYY-MM-DD') as "onDate", balance_cents as "balanceCents" from finance_bank_balances order by on_date`);
    if (!balances.length) return { ready: false };
    const s = await settings();
    const openMonth = balances[0].onDate.slice(0, 7), nowMonth = monthList(1)[0];
    const to = MONTH.test(String(query.to || "")) && query.to >= openMonth && query.to <= nowMonth ? query.to : nowMonth;
    const identity = await db.oneOrNone(`select year_end as "yearEnd" from company_identity where id = 1`).catch(() => null);
    const from = MONTH.test(String(query.from || "")) && query.from <= to ? query.from : yearStart(to, identity?.yearEnd);
    const span = monthsBetween(addMonths(openMonth, 1), to);
    const [rows, entries, codeRows, loans, payments] = await Promise.all([
      span.length ? money(span, feeOf(s)) : [],
      db.any(`select ${ENTRY_COLUMNS} from finance_entries order by spent_on, created_at`),
      db.any(`select key, code from finance_account_codes`).catch(() => []),
      db.any(`select id, principal_cents as "principalCents", to_char(received_on, 'YYYY-MM') as month from finance_loans`).catch(() => []),
      db.any(`select loan_id as "loanId", capital_cents as "capitalCents", to_char(paid_on, 'YYYY-MM') as month from finance_loan_payments`).catch(() => []),
    ]);
    const replaced = bankReplaces(entries);
    const counts = (e, m) => entryMonths(e, [m]).length > 0 && !replaced(e, m);
    // what was already there on the day the books start: loans still owed, and the money put in before
    const early = loans.filter((l) => l.month <= openMonth);
    const loansCents = early.reduce((t, l) => t + Number(l.principalCents), 0)
      - payments.filter((p) => p.month <= openMonth && early.some((l) => l.id === p.loanId)).reduce((t, p) => t + Number(p.capitalCents), 0);
    const funding = {};
    const firstEntry = entries.length ? String(entries[0].spentOn).slice(0, 7) : openMonth;
    for (const e of entries) {
      if (e.kind !== "FUNDING") continue;
      const times = entryMonths(e, monthsBetween(firstEntry < openMonth ? firstEntry : openMonth, openMonth)).length;
      if (times) funding[e.category] = (funding[e.category] || 0) + times * Number(e.amountCents);
    }
    // each later bank check-in against the one before it plus what was recorded in between (the same sum as Overview)
    const flows = new Map(rows.map((r) => [r.month, cashFlow(r)]));
    const between = (a, b) => [...flows.keys()].filter((m) => m > a && m <= b).reduce((t, m) => t + flows.get(m), 0);
    const checks = [];
    for (let i = 1; i < balances.length; i += 1) {
      const prev = balances[i - 1], b = balances[i]; if (b.onDate.slice(0, 7) > to) break;
      checks.push({ onDate: b.onDate, differenceCents: Number(b.balanceCents) - (Number(prev.balanceCents) + between(prev.onDate.slice(0, 7), b.onDate.slice(0, 7))) });
    }
    const accounts = bookAccounts(FINANCE_COST_CATEGORIES, FINANCE_FUNDING_CATEGORIES, Object.fromEntries(codeRows.map((r) => [r.key, r.code])));
    const lines = buildLedger({ rows, entries, opening: { date: balances[0].onDate, bankCents: Number(balances[0].balanceCents), loansCents, funding }, checks, counts,
      costCategories: FINANCE_COST_CATEGORIES, today: todayInSa() });
    const trial = trialBalance(lines, accounts, from);
    return { ready: true, from, to, openedOn: balances[0].onDate, yearEnd: identity?.yearEnd || null, accounts, lines, trial, ...statements(trial) };
  }
  router.get("/finance/books", requireFinanceRead, wrap(async (req, res) => {
    const b = await books(req.query);
    if (!b.ready) return res.json(b);
    const { lines, ...rest } = b;
    res.json({ ...rest, entries: lines.filter((l) => l.date.slice(0, 7) >= b.from).length });
  }));
  // the ledger as a file the accountant loads: Sage, Xero or a plain CSV (the church portal's journal writer)
  router.get("/finance/books/ledger", requireFinanceRead, wrap(async (req, res) => {
    const b = await books(req.query);
    if (!b.ready) throw failure(400, "Add a month-end bank balance first.");
    const target = ["sage", "xero"].includes(String(req.query.target)) ? String(req.query.target) : "plain";
    const out = journalCsv(ledgerForExport(b.lines.filter((l) => l.date.slice(0, 7) >= b.from), b.accounts), { target, from: b.from, to: b.to });
    res.json({ csv: out.csv, filename: `churpay-ledger-${target}-${b.from}-to-${b.to}.csv` });
  }));
  // the accountant's own account codes
  router.put("/finance/books/codes", requireOwner, wrap(async (req, res) => {
    const known = new Set(bookAccounts(FINANCE_COST_CATEGORIES, FINANCE_FUNDING_CATEGORIES).map((a) => a.key));
    const codes = Object.entries(req.body?.codes || {}).filter(([k]) => known.has(k)).map(([k, v]) => [k, text(v, 12)]);
    for (const [, code] of codes) if (code && !/^[A-Za-z0-9][A-Za-z0-9 ./-]{0,11}$/.test(code)) throw failure(400, "A code is up to 12 letters and numbers.");
    await db.tx(async (t) => {
      for (const [key, code] of codes) {
        if (!code) await t.none(`delete from finance_account_codes where key = $1`, [key]);
        else await t.none(`insert into finance_account_codes (key, code, updated_by) values ($1, $2, $3) on conflict (key) do update set code = $2, updated_by = $3, updated_at = now()`, [key, code, actor(req)]);
      }
    });
    res.json({ ok: true });
  }));
  // a notice the owner looked at and is happy with stays away (Overview › Needs a look)
  router.post(
    "/finance/notices/done",
    requireOwner,
    wrap(async (req, res) => {
      const key = text(req.body?.key, 300);
      if (!/^(twice|both|up|high|late):/.test(key)) throw failure(400, "Choose the notice.");
      await db.none(`insert into finance_notices_done (key, done_by) values ($1, $2) on conflict (key) do nothing`, [key, actor(req)]);
      res.json({ ok: true });
    })
  );
  // the import preview's first sort (founder 2026-11-17): a payee sorted before gets the same kind again; a cost line
  // never seen is sorted by CHUR AI when it is on (the owner still checks every line before importing)
  router.post(
    "/finance/import/sort",
    requireOwner,
    wrap(async (req, res) => {
      const lines = (Array.isArray(req.body?.lines) ? req.body.lines.slice(0, 1000) : []).map((l) => ({ description: text(l?.description, 200), cents: Math.round(Number(l?.cents) || 0),
        date: isDate(l?.date) ? l.date : null, balanceCents: l?.balanceCents == null || !Number.isFinite(Number(l.balanceCents)) ? null : Math.round(Number(l.balanceCents)) }));
      if (!lines.length) throw failure(400, "There are no lines to sort.");
      // the month-end balances the statement shows, for the months that have none saved yet
      const savedBalances = await db.any(`select to_char(on_date, 'YYYY-MM-DD') as d from finance_bank_balances`).catch(() => []);
      const balances = monthEndBalances(lines, todayInSa(), savedBalances.map((r) => r.d));
      const past = await db.any(`select kind, category, description, recurring from finance_entries where recurring = false order by spent_on desc, created_at desc limit 4000`);
      const sorted = sortLines(lines, rememberedCategories(past));
      const fresh = sorted.map((r, i) => (r.choice === null ? i : -1)).filter((i) => i >= 0);
      const picked = await aiSortLines(db, { lines: fresh.map((i) => lines[i]), categories: FINANCE_COST_CATEGORIES, actor: actor(req) });
      let ai = 0;
      fresh.forEach((index, n) => { if (picked[n]) { sorted[index] = { choice: `C:${picked[n]}`, why: "new", ai: true }; ai += 1; } });
      res.json({ lines: sorted, ai, balances });
    })
  );
  // bank statement lines, already read from the CSV in the browser and given a category by the owner; a line imported
  // before (same date, amount and description) is skipped, so importing the same statement twice changes nothing
  router.post(
    "/finance/import",
    requireOwner,
    wrap(async (req, res) => {
      const lines = Array.isArray(req.body?.lines) ? req.body.lines.slice(0, 1000) : [];
      if (!lines.length) throw failure(400, "There are no lines to import.");
      let added = 0, skipped = 0;
      await db.tx(async (t) => {
        for (const line of lines) {
          const v = readEntry({ ...line, recurring: false });
          const ref = text(`${v[5]}|${v[4]}|${v[2]}`.toLowerCase(), 300);
          const row = await t.oneOrNone(
            `insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, yearly, office_id, source, bank_ref, created_by)
             values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'BANK',$12,$13) on conflict (bank_ref) where bank_ref is not null do nothing returning id`, [...v, ref, actor(req)]);
          if (row) added += 1; else skipped += 1;
        }
      });
      res.json({ added, skipped });
    })
  );

  return router;
}
