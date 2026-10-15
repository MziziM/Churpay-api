// The owner's Board (founder 2026-10-10: "is the owner portal run like a top CEO… to get investors to pour millions"):
// the measurement layer on top of Finance and the CRM. Everything is computed from live records; the owner adds
// targets, the monthly narrative, risks and decisions.
//
//   GET  /board/scorecard?months=12   the KPIs month by month with targets: MRR, ARR, paying churches, giving
//                                     processed (GPV), take rate, new and lost churches, churn, net revenue retention,
//                                     income per church, CAC, LTV, payback, gross margin, members giving, runway
//   PUT  /board/targets               { metric, month, value }        owner's target for a metric and month
//   GET  /board/cohorts               churches by sign-up month: how many still pay, still give, and how much
//   GET  /board/unit-economics        per church, last 90 days: revenue, cost to serve, margin
//   GET  /board/forecast              12 months at the current pace, at the sales target, and with the raise
//   GET  /board/update?month=YYYY-MM  the investor update for a month (numbers + the owner's words)
//   PUT  /board/update                { month, narrative, asks, publish }
//   GET  /board/update/html?month=    the printable one-pager
//   GET/POST/PATCH/DELETE /board/risks, /board/decisions
import express from "express";
import { readFileSync } from "node:fs";
import { loansOwedCents } from "./finance-loans.js";
import { createMoney, cashAndRunway, monthList, runwayMonths, ONLINE_GIFT_SQL, NOT_DEMO, MONTH_OF } from "./routes.super-finance.js";

const TZ = "Africa/Johannesburg";
const PLAN = JSON.parse(readFileSync(new URL("./data/finance-plan.json", import.meta.url), "utf8"));
// the investor update one-pager in the document template (brand/documents/investor-update.src.html, built by build.py)
const UPDATE_TEMPLATE = readFileSync(new URL("./data/investor-update.html", import.meta.url), "utf8");
const LIVE_CHURCH = `coalesce(c.active, true) and coalesce(c.is_demo, false) = false`;
const LIST = { GROWTH_MONTHLY: 49900, GROWTH_ANNUAL: 499900, CHURCH_PLUS_MONTHLY: 149900, CHURCH_PLUS_ANNUAL: 1499900 };
const METRICS = ["payingChurches", "mrrCents", "gpvCents", "newPaying", "churnPct", "nrrPct", "cacCents", "grossMarginPct", "membersGiving"];
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
// what a CHUR AI answer costs Churpay, per thousand tokens, in cents (override in env when the model price changes)
const AI_CENTS_PER_1K = Number(process.env.CHUR_AI_COST_PER_1K_CENTS || 4);

function failure(status, message) { const e = new Error(message); e.status = status; return e; }
const wrap = (fn) => (req, res) => fn(req, res).catch((err) => {
  if (!err?.status) console.error("[board]", err?.message || err, err?.stack);
  res.status(err?.status || 500).json({ error: err?.status ? err.message : "Something went wrong." });
});
const text = (v, max) => String(v == null ? "" : v).trim().slice(0, max);
const monthKey = (d) => String(d).slice(0, 7);
const monthEnd = (ym) => `(date '${ym}-01' + interval '1 month')`;
const pct = (a, b) => (b ? Math.round((a / b) * 1000) / 10 : null);
const monthlyPrice = (plan, price) => (/ANNUAL/.test(plan) ? Math.round(price / 12) : price);

// the scorecard outside a request (deck and plan scripts): createBoardRouter(...).boardScorecard(months)
export async function boardScorecard(db, months = 12) {
  const r = createBoardRouter({ db, requireSuperRole: () => (req, res, next) => next() });
  return r.boardScorecard(months);
}

export function createBoardRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const requireRead = requireSuperRole("OWNER", "ACCOUNTANT", "STANDBY");
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();
  const { money } = createMoney(db);

  // ---- the paying history: when each church first paid, and when it stopped (for paying-at-month-end, churn, NRR)
  async function payingHistory() {
    return db.any(
      `with firsts as (
         select x.church_id, min(x.at) as first_paid from (
           select i.church_id, i.paid_at as at from church_subscription_invoices i
             where i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at is not null
           union all
           select t.church_id, t.created_at from transactions t join payment_intents pi on pi.id = t.payment_intent_id
             where upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
               and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
         ) x group by x.church_id),
       latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
       select f.church_id as "churchId", c.name, c.created_at as "signedUp", f.first_paid as "firstPaid",
              upper(s.status) as status, upper(s.plan_code) as plan, coalesce(s.price_cents, 0)::bigint as price,
              case when upper(s.status) in ('CANCELED', 'CANCELLED', 'SUSPENDED') then coalesce(s.canceled_at, s.suspended_at) end as "stoppedAt"
       from firsts f join churches c on c.id = f.church_id left join latest s on s.church_id = f.church_id
       where ${LIVE_CHURCH}`
    ).then((rows) => rows.map((r) => ({ ...r, price: Number(r.price) > 0 ? Number(r.price) : (LIST[r.plan] || 0), monthly: monthlyPrice(r.plan || "", Number(r.price) > 0 ? Number(r.price) : (LIST[r.plan] || 0)) })));
  }
  // subscription revenue per church per month (invoices paid + plan payments by card), for NRR
  async function revenueByChurchMonth(from) {
    const rows = await db.any(
      `select church_id as "churchId", month, sum(c)::bigint as c from (
         select i.church_id, ${MONTH_OF("i.paid_at")} as month, i.amount_cents as c from church_subscription_invoices i
           where i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at >= $1::date
         union all
         select t.church_id, ${MONTH_OF("t.created_at")} as month, round(t.amount * 100)::bigint as c
           from transactions t join payment_intents pi on pi.id = t.payment_intent_id
           where upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
             and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED') and t.created_at >= $1::date
             and not exists (select 1 from church_subscription_invoices i where i.church_id = t.church_id and i.status = 'PAID' and i.paid_method = 'CARD'
                             and i.paid_at between t.created_at - interval '2 days' and t.created_at + interval '2 days')
       ) r group by 1, 2`, [from]);
    const m = new Map();
    for (const r of rows) m.set(`${r.churchId}|${r.month}`, Number(r.c));
    return m;
  }

  async function scorecard(count = 12) {
    const months = monthList(Math.min(Math.max(count, 3), 24));
    const from = `${months[0]}-01`;
    const [rows, history, revenue, gpv, givers, targets, cash, loansOwed] = await Promise.all([
      money(months),
      payingHistory(),
      revenueByChurchMonth(`${monthList(24)[0]}-01`),
      db.any(`select ${MONTH_OF("t.created_at")} as month, round(sum(t.amount) * 100)::bigint as c, count(*)::int as n,
                     count(distinct coalesce(t.on_behalf_of_member_id::text, nullif(t.payer_phone, ''), nullif(t.payer_email, ''), t.id::text))::int as givers
              from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
              where ${ONLINE_GIFT_SQL} and t.created_at >= ($1::date - interval '1 day') group by 1`, [from]),
      db.any(`select ${MONTH_OF("t.created_at")} as month, count(distinct t.church_id)::int as n
              from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
              where ${ONLINE_GIFT_SQL} and t.created_at >= ($1::date - interval '1 day') group by 1`, [from]),
      db.any(`select metric, to_char(month, 'YYYY-MM') as month, value::float as value from board_targets where month >= $1::date`, [from]).catch(() => []),
      cashAndRunway(db).catch(() => ({ cash: null, runway: null })),
      loansOwedCents(db),
    ]);
    const gpvBy = new Map(gpv.map((r) => [r.month, r]));
    const planRows = (PLAN.plans.P10 || PLAN.plans[Object.keys(PLAN.plans)[0]]).rows || [];
    const planBy = new Map(planRows.map((r) => [r.month, r]));
    const targetBy = new Map(targets.map((t) => [`${t.metric}|${t.month}`, Number(t.value)]));
    const series = months.map((m, i) => {
      const end = new Date(`${m}-01T00:00:00Z`); end.setUTCMonth(end.getUTCMonth() + 1);
      const startMs = new Date(`${m}-01T00:00:00Z`).getTime(), endMs = end.getTime();
      const payingAtEnd = history.filter((h) => new Date(h.firstPaid).getTime() < endMs && !(h.stoppedAt && new Date(h.stoppedAt).getTime() < endMs));
      const payingAtStart = history.filter((h) => new Date(h.firstPaid).getTime() < startMs && !(h.stoppedAt && new Date(h.stoppedAt).getTime() < startMs));
      const newPaying = history.filter((h) => { const t = new Date(h.firstPaid).getTime(); return t >= startMs && t < endMs; }).length;
      const lost = history.filter((h) => h.stoppedAt && (() => { const t = new Date(h.stoppedAt).getTime(); return t >= startMs && t < endMs; })()).length;
      const mrr = payingAtEnd.reduce((a, h) => a + h.monthly, 0);
      const r = rows[i];
      const g = gpvBy.get(m) || { c: 0, n: 0, givers: 0 };
      // net revenue retention: what the churches that paid a year ago pay now, over what they paid then
      const yearAgo = monthList(13, new Date(`${m}-15T00:00:00Z`))[0];
      const then = history.filter((h) => revenue.get(`${h.churchId}|${yearAgo}`));
      const thenRev = then.reduce((a, h) => a + (revenue.get(`${h.churchId}|${yearAgo}`) || 0), 0);
      const nowRev = then.reduce((a, h) => a + (revenue.get(`${h.churchId}|${m}`) || 0), 0);
      const sales = Number(r.costs.crmCommission || 0) + Number(r.costs.byCategory?.MARKETING || 0) + Number(r.costs.byCategory?.SALES || 0);
      const gross = r.income.total ? Math.round(((r.income.total - r.costs.cardFees - r.costs.kitStock) / r.income.total) * 100) : null;
      return {
        month: m,
        incomeCents: r.income.total, costsCents: r.costs.total, profitCents: r.profit,
        mrrCents: mrr, arrCents: mrr * 12,
        payingChurches: payingAtEnd.length, newPaying, lostPaying: lost,
        churnPct: payingAtStart.length ? Math.round((lost / payingAtStart.length) * 1000) / 10 : (lost ? 100 : 0),
        nrrPct: thenRev ? Math.round((nowRev / thenRev) * 100) : null,
        gpvCents: Number(g.c || 0), gifts: Number(g.n || 0), membersGiving: Number(g.givers || 0),
        takeRatePct: Number(g.c) ? Math.round((r.income.fees / Number(g.c)) * 1000) / 10 : null,
        feesCents: r.income.fees, liveChurches: r.liveChurches,
        incomePerPayingCents: payingAtEnd.length ? Math.round(r.income.total / payingAtEnd.length) : null,
        salesCostCents: sales, grossMarginPct: gross,
        plan: planBy.get(m) ? { paying: planBy.get(m).paying, revenueCents: Math.round(planBy.get(m).revenue * 100), churches: planBy.get(m).churches } : null,
        targets: Object.fromEntries(METRICS.map((k) => [k, targetBy.has(`${k}|${m}`) ? targetBy.get(`${k}|${m}`) : null]).filter((x) => x[1] != null)),
      };
    });
    // trailing-three-month CAC, LTV and payback on each whole month
    for (let i = 0; i < series.length; i += 1) {
      const win = series.slice(Math.max(0, i - 2), i + 1);
      const won = win.reduce((a, s) => a + s.newPaying, 0), spent = win.reduce((a, s) => a + s.salesCostCents, 0);
      const s = series[i];
      s.cacCents = won ? Math.round(spent / won) : null;
      const churn = win.reduce((a, x) => a + (x.churnPct || 0), 0) / win.length / 100;
      const lifetimeMonths = churn > 0 ? Math.min(60, 1 / churn) : 36; // no churn seen yet: assume three years
      s.ltvCents = s.incomePerPayingCents != null && s.grossMarginPct != null ? Math.round(s.incomePerPayingCents * (s.grossMarginPct / 100) * lifetimeMonths) : null;
      s.paybackMonths = s.cacCents != null && s.incomePerPayingCents ? Math.round((s.cacCents / s.incomePerPayingCents) * 10) / 10 : null;
      s.ltvCac = s.ltvCents != null && s.cacCents ? Math.round((s.ltvCents / s.cacCents) * 10) / 10 : null;
    }
    const last = series[series.length - 2] || series[series.length - 1];
    const now = series[series.length - 1];
    return {
      months, series, lastWholeMonth: last.month,
      now: { payingChurches: history.filter((h) => !h.stoppedAt || h.status === "ACTIVE").length, mrrCents: now.mrrCents, arrCents: now.arrCents, cashCents: cash.cash, runwayMonths: cash.runway, loansOwedCents: loansOwed },
      planPath: PLAN.paths?.P || "Investor plan",
    };
  }

  router.get("/board/scorecard", requireRead, wrap(async (req, res) => res.json(await scorecard(Number(req.query.months) || 12))));
  router.boardScorecard = scorecard; // for scripts: the same numbers the portal shows

  router.put("/board/targets", requireOwner, wrap(async (req, res) => {
    const metric = text(req.body?.metric, 40);
    if (!METRICS.includes(metric)) throw failure(400, "Choose a measure.");
    const month = text(req.body?.month, 7);
    if (!/^\d{4}-\d{2}$/.test(month)) throw failure(400, "Choose the month.");
    const value = Number(req.body?.value);
    if (!Number.isFinite(value)) throw failure(400, "Write the target as a number.");
    await db.none(`insert into board_targets (metric, month, value, note, updated_by) values ($1, $2::date, $3, $4, $5)
                   on conflict (metric, month) do update set value = excluded.value, note = excluded.note, updated_by = excluded.updated_by, updated_at = now()`,
      [metric, `${month}-01`, value, text(req.body?.note, 200) || null, actor(req)]);
    res.json({ ok: true });
  }));

  // ---- cohorts: churches by the month they signed up
  router.get("/board/cohorts", requireRead, wrap(async (req, res) => {
    const [cohorts, history, giving30, gpv90] = await Promise.all([
      db.any(`select ${MONTH_OF("c.created_at")} as month, count(*)::int as n, array_agg(c.id::text) as ids from churches c where ${LIVE_CHURCH} group by 1 order by 1`),
      payingHistory(),
      db.any(`select distinct t.church_id::text as id from transactions t left join payment_intents pi on pi.id = t.payment_intent_id where ${ONLINE_GIFT_SQL} and t.created_at > now() - interval '30 days'`),
      db.any(`select t.church_id::text as id, round(sum(t.amount) * 100)::bigint as c from transactions t left join payment_intents pi on pi.id = t.payment_intent_id where ${ONLINE_GIFT_SQL} and t.created_at > now() - interval '90 days' group by 1`),
    ]);
    const paying = new Set(history.filter((h) => !h.stoppedAt && h.status === "ACTIVE").map((h) => h.churchId));
    const everPaid = new Set(history.map((h) => h.churchId));
    const giving = new Set(giving30.map((r) => r.id));
    const gpvBy = new Map(gpv90.map((r) => [r.id, Number(r.c)]));
    res.json({ cohorts: cohorts.map((c) => {
      const ids = c.ids || [];
      return { month: c.month, churches: c.n, everPaid: ids.filter((id) => everPaid.has(id)).length, payingNow: ids.filter((id) => paying.has(id)).length,
        givingNow: ids.filter((id) => giving.has(id)).length, gpv90Cents: ids.reduce((a, id) => a + (gpvBy.get(id) || 0), 0) };
    }) });
  }));

  // ---- unit economics: every live church over the last 90 days
  router.get("/board/unit-economics", requireRead, wrap(async (req, res) => {
    const rows = await db.any(
      `with latest as (select distinct on (church_id) * from church_subscriptions order by church_id, updated_at desc)
       select c.id, c.name, upper(coalesce(s.status, '')) as status, upper(coalesce(s.plan_code, '')) as plan, coalesce(s.price_cents, 0)::bigint as price,
         (select coalesce(sum(i.amount_cents), 0) from church_subscription_invoices i where i.church_id = c.id and i.status = 'PAID' and coalesce(i.kind, 'PLAN') = 'PLAN' and i.paid_at > now() - interval '90 days')::bigint as "subsCents",
         (select coalesce(round(sum(t.amount) * 100), 0) from transactions t join payment_intents pi on pi.id = t.payment_intent_id
            where t.church_id = c.id and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
              and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED') and t.created_at > now() - interval '90 days'
              and not exists (select 1 from church_subscription_invoices i where i.church_id = t.church_id and i.status = 'PAID' and i.paid_method = 'CARD' and i.paid_at between t.created_at - interval '2 days' and t.created_at + interval '2 days'))::bigint as "subsCardCents",
         (select coalesce(round(sum(coalesce(t.platform_fee_amount, 0)) * 100), 0) from transactions t left join payment_intents pi on pi.id = t.payment_intent_id where t.church_id = c.id and ${ONLINE_GIFT_SQL} and t.created_at > now() - interval '90 days')::bigint as "feesCents",
         (select coalesce(round(sum(t.amount) * 100), 0) from transactions t left join payment_intents pi on pi.id = t.payment_intent_id where t.church_id = c.id and ${ONLINE_GIFT_SQL} and t.created_at > now() - interval '90 days')::bigint as "gpvCents",
         (select coalesce(round(sum(coalesce(l.cost_zar, 0)) * 100), 0) from church_message_log l where l.church_id = c.id and l.sent_at > now() - interval '90 days' and l.status not in ('FAILED', 'REJECTED'))::bigint as "messageCents",
         (select coalesce(sum(u.total_tokens), 0) from chur_ai_usage u where u.church_id = c.id and u.created_at > now() - interval '90 days')::bigint as "aiTokens",
         (select count(*) from support_tickets st where st.church_id = c.id and st.created_at > now() - interval '90 days')::int as tickets,
         (select count(*) from members m where m.church_id = c.id and m.deleted_at is null)::int as members
       from churches c left join latest s on s.church_id = c.id where ${LIVE_CHURCH} order by c.name`
    );
    const churches = rows.map((r) => {
      const revenue = Number(r.subsCents) + Number(r.subsCardCents) + Number(r.feesCents);
      const aiCents = Math.round(Number(r.aiTokens) / 1000 * AI_CENTS_PER_1K);
      const cardFees = Number(r.subsCardCents) ? Math.round(Number(r.subsCardCents) * 0.029 * 1.15 + 115) : 0;
      const support = Number(r.tickets) * 2500; // a ticket costs about 20 minutes of someone's time
      const cost = Number(r.messageCents) + aiCents + cardFees + support;
      return { id: r.id, name: r.name, status: r.status, plan: r.plan, members: r.members, revenueCents: revenue, subsCents: Number(r.subsCents) + Number(r.subsCardCents), feesCents: Number(r.feesCents), gpvCents: Number(r.gpvCents),
        costCents: cost, messageCents: Number(r.messageCents), aiCents, cardFeeCents: cardFees, supportCents: support, tickets: r.tickets, marginCents: revenue - cost, marginPct: revenue ? Math.round(((revenue - cost) / revenue) * 100) : null };
    });
    const sum = (k) => churches.reduce((a, c) => a + Number(c[k] || 0), 0);
    res.json({ days: 90, churches, totals: { revenueCents: sum("revenueCents"), costCents: sum("costCents"), marginCents: sum("marginCents"), marginPct: sum("revenueCents") ? Math.round((sum("marginCents") / sum("revenueCents")) * 100) : null, perChurchRevenueCents: churches.length ? Math.round(sum("revenueCents") / churches.length) : 0, perChurchCostCents: churches.length ? Math.round(sum("costCents") / churches.length) : 0 }, aiCentsPer1k: AI_CENTS_PER_1K });
  }));

  // ---- forecast: twelve months three ways
  router.get("/board/forecast", requireRead, wrap(async (req, res) => {
    const sc = await scorecard(6);
    const whole = sc.series.slice(0, -1);
    const last3 = whole.slice(-3);
    const avg = (k) => last3.length ? last3.reduce((a, s) => a + Number(s[k] || 0), 0) / last3.length : 0;
    const start = sc.series[sc.series.length - 1];
    const paying0 = sc.now.payingChurches;
    const arpu = start.mrrCents && paying0 ? Math.round(start.mrrCents / paying0) : 49900;
    const feesPerChurch = whole.length && avg("liveChurches") ? Math.round(avg("feesCents") / avg("liveChurches")) : 1500;
    const churn = Math.min(0.2, Math.max(0, avg("churnPct") / 100));
    const paceNew = Math.max(0, Math.round(avg("newPaying") * 10) / 10);
    const monthlyCost = Math.round(avg("costsCents")) || 0;
    const reps = await db.one(`select count(*)::int as n from sales_reps r join super_admin_credentials c on lower(c.email) = lower(r.email) and c.super_role = 'SALES' where r.active`).then((r) => r.n).catch(() => 1);
    const target = await db.oneOrNone(`select coalesce(sum(monthly_target), 0)::int as t from sales_reps where active`).then((r) => Number(r?.t) || reps * 10).catch(() => reps * 10);
    const cash0 = Number(sc.now.cashCents || 0);
    const months = monthList(13).slice(1).map((m) => m); // the next twelve
    const nextMonths = []; { const d = new Date(); d.setUTCDate(1); for (let i = 1; i <= 12; i += 1) { const x = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + i, 1)); nextMonths.push(x.toISOString().slice(0, 7)); } }
    function run(newPerMonth, extraCostPerMonth, extraCashIn) {
      let paying = paying0, cash = cash0 + (extraCashIn || 0); const out = [];
      for (const m of nextMonths) {
        paying = Math.max(0, paying * (1 - churn) + newPerMonth);
        const revenue = Math.round(paying * arpu + Math.max(paying, 1) * feesPerChurch);
        const cost = monthlyCost + extraCostPerMonth + Math.round(newPerMonth * 30000); // commission R300 a church
        cash += revenue - cost;
        out.push({ month: m, paying: Math.round(paying * 10) / 10, revenueCents: revenue, costCents: cost, cashCents: Math.round(cash) });
      }
      return out;
    }
    const raisePlan = (PLAN.plans.P10?.rows || []).filter((r) => nextMonths.includes(r.month)).map((r) => ({ month: r.month, paying: r.paying, revenueCents: Math.round(r.revenue * 100), costCents: Math.round(r.cost * 100), cashCents: Math.round(r.cash * 100), reps: r.reps }));
    res.json({
      assumptions: { payingNow: paying0, arpuCents: arpu, feesPerChurchCents: feesPerChurch, churnPct: Math.round(churn * 1000) / 10, newPerMonthPace: paceNew, newPerMonthTarget: target, reps, monthlyCostCents: monthlyCost, cashCents: cash0 },
      pace: run(paceNew, 0, 0),
      target: run(target, 0, 0),
      raise: raisePlan.length ? raisePlan : run(target * 2, 25000000, 1200000000),
      raiseLabel: PLAN.paths?.P || "Investor plan",
    });
  }));

  // ---- the monthly investor update
  async function updateFor(ym) {
    if (!/^\d{4}-\d{2}$/.test(ym)) throw failure(400, "Choose the month.");
    const sc = await scorecard(13);
    const i = sc.series.findIndex((s) => s.month === ym);
    if (i < 0) throw failure(404, "That month is not on the scorecard yet.");
    const s = sc.series[i], prev = sc.series[i - 1] || null;
    const words = await db.oneOrNone(`select narrative, asks, published_at as "publishedAt", updated_at as "updatedAt" from board_updates where month = $1::date`, [`${ym}-01`]).catch(() => null);
    const d = (k) => (prev ? Number(s[k] || 0) - Number(prev[k] || 0) : null);
    // the highlights read as sentences a person would write: whole rands with a space, plurals right, months by name
    const R = (c) => `R${Math.round(Number(c || 0) / 100).toLocaleString("en-ZA").replace(/,/g, " ")}`;
    const plural = (n, one, many) => `${n} ${Number(n) === 1 ? one : many}`;
    const monthName = (m) => new Date(`${m}-15T00:00:00Z`).toLocaleDateString("en-ZA", { month: "long", timeZone: TZ });
    const change = prev ? (d("mrrCents") === 0 ? `the same as ${monthName(prev.month)}` : `${d("mrrCents") > 0 ? "up" : "down"} ${R(Math.abs(d("mrrCents")))} on ${monthName(prev.month)}`) : "";
    const highlights = [
      `Monthly recurring revenue ${R(s.mrrCents)}${change ? `, ${change}` : ""}`,
      `${plural(s.payingChurches, "paying church", "paying churches")}${s.newPaying || s.lostPaying ? ` · ${s.newPaying} new, ${s.lostPaying} lost` : " · no change"}`,
      `${R(s.gpvCents)} given through Churpay by ${plural(s.membersGiving, "giver", "givers")} at ${plural(s.liveChurches, "church", "churches")}`,
      `Income ${R(s.incomeCents)} against costs ${R(s.costsCents)}: ${s.profitCents >= 0 ? "a profit" : "a loss"} of ${R(Math.abs(s.profitCents))}`,
      sc.now.runwayMonths != null ? `${plural(sc.now.runwayMonths, "month", "months")} of runway at this pace` : (sc.now.cashCents == null ? "Runway not shown yet: a month-end bank balance is still to be added" : "Not losing money at this pace"),
    ].concat(sc.now.loansOwedCents ? [`${R(sc.now.loansOwedCents)} still owed on loans`] : []);
    return { month: ym, metrics: s, previous: prev, now: sc.now, highlights, narrative: words?.narrative || "", asks: words?.asks || "", publishedAt: words?.publishedAt || null, updatedAt: words?.updatedAt || null };
  }
  router.get("/board/update", requireRead, wrap(async (req, res) => res.json(await updateFor(text(req.query.month, 7) || monthList(2)[0]))));
  router.put("/board/update", requireOwner, wrap(async (req, res) => {
    const ym = text(req.body?.month, 7); if (!/^\d{4}-\d{2}$/.test(ym)) throw failure(400, "Choose the month.");
    await db.none(`insert into board_updates (month, narrative, asks, published_at, updated_by) values ($1::date, $2, $3, case when $4 then now() end, $5)
                   on conflict (month) do update set narrative = excluded.narrative, asks = excluded.asks, published_at = case when $4 then coalesce(board_updates.published_at, now()) else board_updates.published_at end, updated_by = excluded.updated_by, updated_at = now()`,
      [`${ym}-01`, text(req.body?.narrative, 6000) || null, text(req.body?.asks, 2000) || null, req.body?.publish === true, actor(req)]);
    res.json(await updateFor(ym));
  }));
  router.get("/board/update/html", requireRead, wrap(async (req, res) => {
    const u = await updateFor(text(req.query.month, 7) || monthList(2)[0]);
    const R = (c) => `R${(Number(c || 0) / 100).toLocaleString("en-ZA", { maximumFractionDigits: 0 }).replace(/,/g, " ")}`;
    const esc = (v) => String(v == null ? "" : v).replace(/[&<>"]/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[ch]));
    const m = u.metrics, label = new Date(`${u.month}-15T00:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: TZ });
    const row = (il, title, small) => `<div><svg class="il" aria-hidden="true"><use href="#${il}"/></svg><span><b>${esc(title)}</b>${small ? `<small>${esc(small)}</small>` : ""}</span></div>`;
    const words = (title, body) => body ? `<div class="card"><h3>${esc(title)}</h3><div class="words">${esc(body)}</div></div>` : "";
    const fill = {
      MONTH: esc(label), PREPARED: esc(new Date().toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: TZ })),
      MRR: R(m.mrrCents), ARR: R(m.arrCents), PAYING: String(m.payingChurches), NEW: String(m.newPaying), LOST: String(m.lostPaying),
      GPV: R(m.gpvCents), GIFTS: String(m.gifts), GIVERS: String(m.membersGiving),
      PROFIT_LABEL: m.profitCents >= 0 ? "Profit" : "Loss", PROFIT: R(Math.abs(m.profitCents)), INCOME: R(m.incomeCents), COSTS: R(m.costsCents),
      HIGHLIGHTS: u.highlights.map((h, i) => row(["il-growth", "il-give", "il-greeter", "il-counter", "il-support"][i % 5], h, "")).join("") || row("il-notes", "A quiet month", "Nothing stood out in the numbers"),
      NARRATIVE: words("From the founder", u.narrative), ASKS: words("Where you can help", u.asks),
      TAKE: m.takeRatePct == null ? "–" : `${m.takeRatePct}%`, FEES: R(m.feesCents), MARGIN: m.grossMarginPct == null ? "–" : `${m.grossMarginPct}%`,
      CAC: m.cacCents == null ? "not yet measurable" : R(m.cacCents), LTV: m.ltvCents == null ? "–" : R(m.ltvCents), PAYBACK: m.paybackMonths == null ? "–" : `${m.paybackMonths} months`,
      CHURN: m.churnPct == null ? "–" : `${m.churnPct}%`, NRR: m.nrrPct == null ? "net revenue retention: not a year in yet" : `net revenue retention ${m.nrrPct}%`,
      CASH: u.now.cashCents == null ? "not set" : R(u.now.cashCents), RUNWAY: u.now.cashCents == null ? "add a month-end bank balance in Finance" : u.now.runwayMonths == null ? "not losing money at this pace" : `${u.now.runwayMonths} months of runway at this pace`,
    };
    const html = UPDATE_TEMPLATE.replace(/\{\{([A-Z_]+)\}\}/g, (all, key) => (key in fill ? fill[key] : all));
    res.setHeader("Cache-Control", "no-store"); res.type("html").send(html);
  }));

  // ---- risks and decisions
  const RISK_COLUMNS = `id, title, detail, owner, likelihood, impact, mitigation, status, to_char(review_on, 'YYYY-MM-DD') as "reviewOn", created_at as "createdAt", updated_at as "updatedAt"`;
  router.get("/board/risks", requireRead, wrap(async (req, res) => res.json({ risks: await db.any(`select ${RISK_COLUMNS} from board_risks order by (status = 'CLOSED'), (likelihood * impact) desc, created_at`) })));
  function riskBody(b) {
    const title = text(b.title, 160); if (!title) throw failure(400, "Name the risk.");
    const n = (v, d) => { const x = Number(v); return Number.isFinite(x) && x >= 1 && x <= 5 ? Math.round(x) : d; };
    const status = ["OPEN", "WATCH", "CLOSED"].includes(String(b.status || "").toUpperCase()) ? String(b.status).toUpperCase() : "OPEN";
    const reviewOn = /^\d{4}-\d{2}-\d{2}$/.test(String(b.reviewOn || "")) ? b.reviewOn : null;
    return [title, text(b.detail, 2000) || null, text(b.owner, 120) || null, n(b.likelihood, 3), n(b.impact, 3), text(b.mitigation, 2000) || null, status, reviewOn];
  }
  router.post("/board/risks", requireOwner, wrap(async (req, res) => {
    const v = riskBody(req.body || {});
    const row = await db.one(`insert into board_risks (title, detail, owner, likelihood, impact, mitigation, status, review_on, created_by) values ($1,$2,$3,$4,$5,$6,$7,$8,$9) returning ${RISK_COLUMNS}`, [...v, actor(req)]);
    res.status(201).json({ risk: row });
  }));
  router.patch("/board/risks/:id", requireOwner, wrap(async (req, res) => {
    if (!UUID_RE.test(req.params.id)) throw failure(404, "Risk not found.");
    const v = riskBody(req.body || {});
    const row = await db.oneOrNone(`update board_risks set title=$2, detail=$3, owner=$4, likelihood=$5, impact=$6, mitigation=$7, status=$8, review_on=$9, updated_at=now() where id=$1 returning ${RISK_COLUMNS}`, [req.params.id, ...v]);
    if (!row) throw failure(404, "Risk not found.");
    res.json({ risk: row });
  }));
  const DECISION_COLUMNS = `id, to_char(decided_on, 'YYYY-MM-DD') as "decidedOn", decision, why, owner, to_char(revisit_on, 'YYYY-MM-DD') as "revisitOn", created_at as "createdAt"`;
  router.get("/board/decisions", requireRead, wrap(async (req, res) => res.json({ decisions: await db.any(`select ${DECISION_COLUMNS} from board_decisions order by decided_on desc, created_at desc limit 200`) })));
  router.post("/board/decisions", requireOwner, wrap(async (req, res) => {
    const decision = text(req.body?.decision, 500); if (!decision) throw failure(400, "Write the decision.");
    const on = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.decidedOn || "")) ? req.body.decidedOn : null;
    const revisit = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.revisitOn || "")) ? req.body.revisitOn : null;
    const row = await db.one(`insert into board_decisions (decided_on, decision, why, owner, revisit_on, created_by) values (coalesce($1::date, current_date), $2, $3, $4, $5, $6) returning ${DECISION_COLUMNS}`,
      [on, decision, text(req.body?.why, 2000) || null, text(req.body?.owner, 120) || null, revisit, actor(req)]);
    res.status(201).json({ decision: row });
  }));
  router.delete("/board/decisions/:id", requireOwner, wrap(async (req, res) => {
    if (!UUID_RE.test(req.params.id)) throw failure(404, "Not found.");
    await db.none(`delete from board_decisions where id = $1`, [req.params.id]);
    res.json({ ok: true });
  }));

  return router;
}
