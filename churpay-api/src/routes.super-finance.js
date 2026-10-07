// Finance: the business's money in one owner tab (founder 2026-10-07: "a financial management tab in owner so that we
// can have all the financial happenings in the business and projections that we can show investors, without searching
// for spreadsheets all over"). Income is read from Churpay's own records; team pay from Team pay; every other cost is
// added once (monthly ones repeat) or imported from the bank statement. Projections are the funding model behind the
// investor deck (src/data/finance-plan.json, from brand/documents/funding/model.py). Owner only.
import express from "express";
import { readFileSync } from "node:fs";

const TZ = "Africa/Johannesburg";
const PLAN = JSON.parse(readFileSync(new URL("./data/finance-plan.json", import.meta.url), "utf8"));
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
const MONTH_OF = (col) => `to_char(date_trunc('month', (${col} at time zone '${TZ}')), 'YYYY-MM')`;
// the same rule as the CRM's plan vs actual: online gifts, paid, not subscriptions or tickets, demo churches left out
const NOT_DEMO = (col) => `${col} not in (select id from churches where coalesce(is_demo, false) = true)`;
const ONLINE_GIFT_SQL = `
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
export function entryMonths(entry, months) {
  const start = String(entry.spentOn).slice(0, 7);
  if (!entry.recurring) return months.includes(start) ? [start] : [];
  const stop = entry.endMonth ? String(entry.endMonth).slice(0, 7) : null;
  return months.filter((m) => m >= start && (!stop || m <= stop));
}
// months of runway: cash left over the average loss of the last three full months (none when profitable)
export function runwayMonths(cashCents, monthlyProfitCents) {
  const recent = monthlyProfitCents.slice(-4, -1).filter((n) => Number.isFinite(n));
  if (!recent.length) return null;
  const burn = -recent.reduce((a, b) => a + b, 0) / recent.length;
  if (burn <= 0) return null;
  return Math.max(0, Math.floor(cashCents / burn));
}

export function createFinanceRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();
  const ENTRY_COLUMNS = `id, kind, category, description, supplier, amount_cents as "amountCents", spent_on as "spentOn", recurring,
    end_month as "endMonth", source, bank_ref as "bankRef", note, created_by as "createdBy", created_at as "createdAt"`;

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
         where i.status = 'PAID' and i.paid_at is not null and coalesce(i.kind, 'PLAN') = 'PLAN' and ${NOT_DEMO("i.church_id")} and i.paid_at >= ($1::date - interval '1 day') group by 1`),
      q(`select ${MONTH_OF("p.paid_at")} as month, sum(p.amount_cents)::bigint as c,
                sum(p.amount_cents) filter (where p.method = 'CARD')::bigint as card, count(*) filter (where p.method = 'CARD')::int as "cardN"
         from church_message_topups p
         where p.status = 'PAID' and p.paid_at is not null and ${NOT_DEMO("p.church_id")} and p.paid_at >= ($1::date - interval '1 day') group by 1`),
      q(`select ${MONTH_OF("h.paid_at")} as month, sum(h.price_cents * h.quantity)::bigint as c, sum(h.cost_cents * h.quantity)::bigint as cost
         from sales_hardware_sales h where h.status = 'PAID' and h.paid_at is not null and h.paid_at >= ($1::date - interval '1 day') group by 1`),
      // Team pay: what each month's run costs Churpay (gross pay, plus UIF and SDL on top)
      q(`select to_char(r.month, 'YYYY-MM') as month, sum(i.gross_cents + i.uif_employer_cents + i.sdl_cents)::bigint as c,
                sum(i.commission_cents + i.bonus_cents + i.kit_cents)::bigint as commission
         from team_pay_runs r join team_pay_items i on i.run_id = r.id where r.status in ('APPROVED', 'PAID') and r.month >= $1::date group by 1`)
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
    const n = (map, m, k = "c") => Number(map.get(m)?.[k] || 0);
    return months.map((m) => {
      const income = { fees: n(fees, m), subscriptions: n(subsCard, m) + n(invoices, m), packs: n(packs, m), kit: n(kit, m) };
      income.total = income.fees + income.subscriptions + income.packs + income.kit;
      const byCategory = {}; let funding = 0;
      for (const e of entries) {
        if (!entryMonths(e, [m]).length) continue;
        if (e.kind === "FUNDING") { funding += Number(e.amountCents); continue; }
        byCategory[e.category] = (byCategory[e.category] || 0) + Number(e.amountCents);
      }
      // Paystack's fee on money churches pay Churpay by card (subscriptions, message packs); Churpay does not store it,
      // so it is the rate in Finance settings: 2.9% + R1, plus VAT (Churpay is not VAT-registered, so it cannot claim it)
      const cardCents = n(subsCard, m) + n(invoices, m, "card") + n(packs, m, "card");
      const cardCount = n(subsCard, m, "n") + n(invoices, m, "cardN") + n(packs, m, "cardN");
      const cardFees = cardCount ? Math.round((cardCents * fee.bp / 10000 + cardCount * fee.fixedCents) * (fee.vat ? 1.15 : 1)) : 0;
      const costs = { team: n(team, m), crmCommission: n(crmCommission, m), kitStock: n(kit, m, "cost"), cardFees, byCategory };
      costs.total = costs.team + costs.crmCommission + costs.kitStock + costs.cardFees + Object.values(byCategory).reduce((a, b) => a + b, 0);
      return { month: m, income, costs, profit: income.total - costs.total, funding, liveChurches: n(live, m, "live") };
    });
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

  router.get(
    "/finance",
    requireOwner,
    wrap(async (req, res) => {
      const count = Math.min(Math.max(Number(req.query.months) || 12, 3), 24);
      const months = monthList(count);
      const s = await settings();
      const [rows, entries, balances, owed] = await Promise.all([
        money(months, feeOf(s)),
        db.any(`select ${ENTRY_COLUMNS} from finance_entries order by spent_on desc, created_at desc limit 300`),
        db.any(`select id, on_date as "onDate", balance_cents as "balanceCents", note from finance_bank_balances order by on_date`),
        debtors(),
      ]);
      // cash: the latest month-end bank balance, plus every month's profit and money in since; each balance is also
      // checked against the one before it (balance before + what happened in between = what the bank should say)
      let cash = null; const checks = [];
      if (balances.length) {
        const first = monthOfDate(balances[0].onDate);
        const span = monthList(36).filter((m) => m > first);
        const flows = new Map((span.length ? await money(span, feeOf(s)) : []).map((r) => [r.month, r.profit + r.funding]));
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
      res.json({
        settings: s, months: rows, entries, cash, balances, checks, debtors: owed,
        owedCents: owed.reduce((a, d) => a + Number(d.amountCents || 0), 0),
        runway: cash == null ? null : runwayMonths(cash, rows.map((r) => r.profit)),
        categories: FINANCE_COST_CATEGORIES, fundingCategories: FINANCE_FUNDING_CATEGORIES,
        plan: { source: PLAN.source, paths: PLAN.paths, rates: PLAN.rates, path: s?.planPath || "P", rate: s?.planRate || "10", ...plan },
        scenarios: PLAN.rates.map((r) => ({ rate: r, low: PLAN.plans[`${s?.planPath || "P"}${r}`].low, firstProfit: PLAN.plans[`${s?.planPath || "P"}${r}`].firstProfit })),
      });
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
      recurring && /^\d{4}-\d{2}$/.test(String(b.endMonth || "")) ? `${b.endMonth}-01` : null, text(b.note, 300) || null];
  }
  router.post(
    "/finance/entries",
    requireOwner,
    wrap(async (req, res) => {
      const v = readEntry(req.body || {});
      const row = await db.one(
        `insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, source, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,'MANUAL',$10) returning ${ENTRY_COLUMNS}`, [...v, actor(req)]);
      res.status(201).json({ entry: row });
    })
  );
  router.patch(
    "/finance/entries/:id",
    requireOwner,
    wrap(async (req, res) => {
      const v = readEntry(req.body || {});
      const row = await db.oneOrNone(
        `update finance_entries set kind=$1, category=$2, description=$3, supplier=$4, amount_cents=$5, spent_on=$6, recurring=$7, end_month=$8, note=$9, updated_at=now()
         where id=$10 returning ${ENTRY_COLUMNS}`, [...v, uuid(req.params.id)]);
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
            `insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, recurring, end_month, note, source, bank_ref, created_by)
             values ($1,$2,$3,$4,$5,$6,$7,$8,$9,'BANK',$10,$11) on conflict (bank_ref) where bank_ref is not null do nothing returning id`, [...v, ref, actor(req)]);
          if (row) added += 1; else skipped += 1;
        }
      });
      res.json({ added, skipped });
    })
  );

  return router;
}
