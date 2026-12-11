// Reports for the pastor and the board (founder 2026-10-21: "pastors are professionals… we need to give them best
// graphs with trends… financial, people, services"). One call gathers every section the person may see, from what
// Churpay already keeps (gifts, other income, expenses, budgets, statements, people, check-ins, groups, rosters).
// Giving uses the same rules as Finance › Reports: finalised gifts (PAID or CONFIRMED), dated by the service date,
// event tickets left out of giving. Who sees what (founder: "your suggestion, allowing main admin full access"):
// the main admin and the pastor see everything, finance sees the money, a group or team leader sees their own groups.
// Plans (founder: "your suggestion"): the Pastor's view on every plan; the full reports on Growth and up.

export const REPORT_SECTIONS = ["overview", "giving", "finance", "people", "services", "ministry"];
const FULL_PLANS = new Set(["GROWTH", "CHURCH_PLUS", "ENTERPRISE"]);
const LEADER_ROLES = new Set(["connect_group_leader", "kids_team", "prayer_team_lead", "teacher", "usher", "volunteer", "comms"]);
const DAY = /^\d{4}-\d{2}-\d{2}$/;

/** What this role on this plan may open. `money` / `people` say which halves of the Pastor's view it gets. */
export function reportAccess(role, tierCode) {
  const r = String(role || "").toLowerCase();
  const full = FULL_PLANS.has(String(tierCode || "").toUpperCase());
  let sections = [];
  let money = false, people = false, leader = false;
  if (r === "admin" || r === "super" || r === "pastor") { sections = REPORT_SECTIONS.slice(); money = true; people = true; }
  else if (r === "finance" || r === "accountant") { sections = ["overview", "giving", "finance"]; money = true; }
  else if (LEADER_ROLES.has(r)) { sections = ["ministry"]; leader = true; }
  const locked = full ? [] : sections.filter((s) => s !== "overview" && !leader);
  if (!full) sections = sections.filter((s) => s === "overview" || leader);
  return { role: r, sections, locked, money, people, leader, full, plan: String(tierCode || "STARTER").toUpperCase() };
}

const iso = (d) => d.toISOString().slice(0, 10);
const addDays = (s, n) => { const d = new Date(`${s}T12:00:00Z`); d.setUTCDate(d.getUTCDate() + n); return iso(d); };
const monthStart = (s) => `${s.slice(0, 7)}-01`;
const addMonths = (s, n) => { const d = new Date(`${monthStart(s)}T12:00:00Z`); d.setUTCMonth(d.getUTCMonth() + n); return iso(d); };
const lastYear = (s) => `${Number(s.slice(0, 4)) - 1}${s.slice(4)}`.replace(/-02-29$/, "-02-28");
const num = (v) => Math.round(Number(v || 0) * 100) / 100;
const int = (v) => Math.trunc(Number(v || 0));
const pct = (a, b) => (b ? Math.round(((a - b) / b) * 1000) / 10 : null);
const todaySa = () => new Date(Date.now() + 2 * 3600e3).toISOString().slice(0, 10);

/** The period asked for, clamped: dates as YYYY-MM-DD, never past today, at most two years long. */
export function reportPeriod({ from, to, fyStart } = {}) {
  const today = todaySa();
  let t = DAY.test(String(to || "")) ? String(to) : today;
  if (t > today) t = today;
  let f = DAY.test(String(from || "")) ? String(from) : monthStart(t);
  if (f > t) f = monthStart(t);
  if (f < addDays(t, -731)) f = addDays(t, -731);
  const fy = Math.min(12, Math.max(1, int(fyStart) || 1));
  const fyFrom = (() => { const y = Number(t.slice(0, 4)), m = Number(t.slice(5, 7)); const sy = m >= fy ? y : y - 1; return `${sy}-${String(fy).padStart(2, "0")}-01`; })();
  return { from: f, to: t, fyStart: fy, fyFrom, fyTo: addDays(addMonths(fyFrom, 12), -1) };
}

/**
 * sql: the shared fragments from routes.payments.js (TX_BASE_STATUS_EXPR, TX_EFFECTIVE_DATE_SQL, PI_SOURCE_UPPER_SQL,
 * TX_REFUND_JSON_SQL, CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL, VISITOR_TAG_SQL(alias)), so the totals match Finance.
 */
/** Passes a query only the parameters it uses, renumbered ($1, $4, $6 → $1, $2, $3): Postgres refuses unused ones. */
export function fitParams(text, params) {
  const used = [...new Set([...String(text).matchAll(/\$(\d+)/g)].map((m) => Number(m[1])))].sort((x, y) => x - y);
  const map = new Map(used.map((n, i) => [n, i + 1]));
  return [String(text).replace(/\$(\d+)/g, (_, n) => `$${map.get(Number(n))}`), used.map((n) => params[n - 1])];
}

export async function buildPastorReport(rawDb, { churchId, period, access, campusId = null, leaderPk = null, sql = REPORT_SQL }) {
  const db = { one: (t, p) => rawDb.one(...fitParams(t, p)), any: (t, p) => rawDb.any(...fitParams(t, p)) };
  const P = period;
  const campus = /^[0-9a-f-]{36}$/i.test(String(campusId || "")) ? campusId : null;
  const want = new Set(access.sections);
  const out = { period: P, access: { sections: access.sections, locked: access.locked, plan: access.plan, role: access.role }, generatedAt: new Date().toISOString() };
  const safe = async (label, fn, fallback) => {
    try { return await fn(); } catch (err) {
      if (err?.code === "42P01" || err?.code === "42703") return fallback;
      console.error(`[pastor-reports] ${label}`, err?.message || err);
      return fallback;
    }
  };

  const STATUS = ["PAID", "CONFIRMED"];
  const DATE = sql.TX_EFFECTIVE_DATE_SQL;
  const GIFT = `t.church_id = $1 and upper(${sql.TX_BASE_STATUS_EXPR}) = any($4) and ($5::uuid is null or coalesce(t.campus_id, pi.campus_id) = $5::uuid)`;
  const NOT_TICKET = `${sql.PI_SOURCE_UPPER_SQL} <> 'EVENT_TICKET'`;
  const GIVER = `coalesce(nullif(pi.metadata->>'memberId', ''), t.on_behalf_of_member_id::text,
      nullif(right(regexp_replace(coalesce(pi.payer_phone, t.payer_phone, ''), '\\D', '', 'g'), 9), ''), nullif(lower(coalesce(pi.payer_email, t.payer_email, '')), ''))`;
  const METHOD = `(case
      when lower(coalesce(t.provider, '')) = 'cash' or ${sql.PI_SOURCE_UPPER_SQL} in ('CASH', 'CASH_COUNT') then 'cash'
      when ${sql.PI_SOURCE_UPPER_SQL} like 'ADMIN_STATEMENT%' or lower(coalesce(t.channel, '')) in ('eft', 'bank', 'bank_transfer') then 'eft'
      when lower(coalesce(t.channel, '')) in ('door_kiosk', 'kiosk', 'qr') or ${sql.PI_SOURCE_UPPER_SQL} like '%KIOSK%' then 'qr'
      when lower(coalesce(t.provider, '')) = 'manual' then 'office'
      when lower(coalesce(t.channel, '')) = 'web' or ${sql.PI_SOURCE_UPPER_SQL} in ('PUBLIC_GIVE', 'SHARE_LINK', 'GIVING_LINK') then 'web'
      else 'app' end)`;
  const FROM_GIFTS = `from transactions t left join payment_intents pi on pi.id = t.payment_intent_id`;
  const base = [churchId, P.from, P.to, STATUS, campus];
  const trendFrom = addMonths(P.to, -11); // twelve months, ending with the month of `to`

  // ---------- giving (money) ----------
  if (access.money) {
    const g = {};
    const totals = await safe("giving totals", () => db.one(
      `select coalesce(sum(t.amount) filter (where ${DATE} between $2::date and $3::date), 0)::numeric(14,2) as now,
              coalesce(sum(t.amount) filter (where ${DATE} between $6::date and $7::date), 0)::numeric(14,2) as before,
              coalesce(sum(t.amount) filter (where ${DATE} between $8::date and $3::date), 0)::numeric(14,2) as fy,
              count(*) filter (where ${DATE} between $2::date and $3::date)::int as gifts,
              count(distinct ${GIVER}) filter (where ${DATE} between $2::date and $3::date)::int as givers
         ${FROM_GIFTS} where ${GIFT} and ${NOT_TICKET} and ${DATE} >= least($6::date, $8::date)`,
      [...base, lastYear(P.from), lastYear(P.to), P.fyFrom]), {});
    g.total = num(totals.now); g.lastYear = num(totals.before); g.change = pct(num(totals.now), num(totals.before));
    g.financialYear = num(totals.fy); g.gifts = int(totals.gifts); g.givers = int(totals.givers);
    g.averageGift = g.gifts ? Math.round(g.total / g.gifts) : 0;

    const months = await safe("giving by month", () => db.any(
      `with g as (select date_trunc('month', ${DATE})::date as mo, sum(t.amount) as total, coalesce(sum(t.amount) filter (where ${METHOD} <> 'cash'), 0) as digital
                    ${FROM_GIFTS} where ${GIFT} and ${NOT_TICKET} and ${DATE} >= ($6::date - interval '1 year')::date and ${DATE} <= $3::date group by 1),
            m as (select generate_series($6::date, date_trunc('month', $3::date)::date, interval '1 month')::date as s)
       select to_char(m.s, 'YYYY-MM') as month, coalesce(a.total, 0)::numeric(14,2) as now, coalesce(b.total, 0)::numeric(14,2) as before, coalesce(a.digital, 0)::numeric(14,2) as digital
         from m left join g a on a.mo = m.s left join g b on b.mo = (m.s - interval '1 year')::date
        order by m.s`,
      [...base, trendFrom]), []);
    g.months = months.map((r) => ({ month: r.month, total: num(r.now), lastYear: num(r.before), digitalShare: num(r.now) ? Math.round((num(r.digital) / num(r.now)) * 100) : null }));

    if (want.has("giving")) {
      g.byFund = (await safe("by fund", () => db.any(
        `select f.name, count(*)::int as gifts, sum(t.amount)::numeric(14,2) as total ${FROM_GIFTS} join funds f on f.id = t.fund_id
          where ${GIFT} and ${NOT_TICKET} and ${DATE} between $2::date and $3::date group by f.name order by 3 desc limit 8`, base), [])).map((r) => ({ name: r.name, gifts: int(r.gifts), total: num(r.total) }));
      g.byMethod = (await safe("by method", () => db.any(
        `select ${METHOD} as method, count(*)::int as gifts, sum(t.amount)::numeric(14,2) as total ${FROM_GIFTS}
          where ${GIFT} and ${NOT_TICKET} and ${DATE} between $2::date and $3::date group by 1 order by 3 desc`, base), [])).map((r) => ({ method: r.method, gifts: int(r.gifts), total: num(r.total) }));
      const givers = await safe("givers", () => db.one(
        `with gifts as (select ${GIVER} as k, ${DATE} as d ${FROM_GIFTS} where ${GIFT} and ${NOT_TICKET}),
              firsts as (select k, min(d) as first from gifts where k is not null group by k)
         select (select count(*) from firsts where first between $2::date and $3::date)::int as first_time,
                (select count(*) from recurring_givings r where r.church_id = $1 and upper(coalesce(r.status, '')) = 'ACTIVE')::int as recurring`, base), {});
      g.firstTimeGivers = int(givers.first_time); g.recurringGivers = int(givers.recurring);
      g.funds = (await safe("fund targets", () => db.any(
        `select f.name, f.monthly_target as target,
                coalesce((select sum(t.amount) ${FROM_GIFTS} where ${GIFT} and t.fund_id = f.id and date_trunc('month', ${DATE}) = date_trunc('month', $3::date)), 0)::numeric(14,2) as raised
           from funds f where f.church_id = $1 and coalesce(f.active, true) and coalesce(f.monthly_target, 0) > 0 order by f.monthly_target desc limit 6`, base), [])).map((r) => ({ name: r.name, target: num(r.target), raised: num(r.raised), kind: "month" }));
      g.projects = (await safe("projects", () => db.any(
        `select p.title as name, p.target_amount as target, to_char(p.ends_at, 'YYYY-MM-DD') as ends,
                coalesce((select sum(t.amount) ${FROM_GIFTS} where t.church_id = $1 and upper(${sql.TX_BASE_STATUS_EXPR}) = any($4) and t.project_id = p.id), 0)::numeric(14,2) as raised
           from church_projects p where p.church_id = $1 and coalesce(p.target_amount, 0) > 0 and upper(coalesce(p.status, '')) in ('ACTIVE', 'APPROVED', 'PUBLISHED', 'LIVE')
          order by p.created_at desc limit 4`, base), [])).map((r) => ({ name: r.name, target: num(r.target), raised: num(r.raised), ends: r.ends }));
      const pledges = await safe("pledges", () => db.one(
        `select count(*)::int as count, count(distinct coalesce(p.member_id::text, lower(p.donor_email), p.donor_phone, p.id::text))::int as people,
                coalesce(sum(p.pledged_amount), 0)::numeric(14,2) as pledged,
                coalesce(sum(least(p.pledged_amount, coalesce((
                  select sum(t.amount) ${FROM_GIFTS}
                   where t.church_id = p.church_id and upper(${sql.TX_BASE_STATUS_EXPR}) = any($4) and (p.fund_id is null or t.fund_id = p.fund_id)
                     and ${DATE} >= p.start_date and (p.target_date is null or ${DATE} <= p.target_date)
                     and ((p.member_id is not null and (coalesce(pi.metadata->>'memberId', '') = p.member_id::text or t.on_behalf_of_member_id = p.member_id))
                       or (p.member_id is null and nullif(lower(p.donor_email), '') is not null and lower(coalesce(pi.payer_email, t.payer_email, '')) = lower(p.donor_email)))), 0))), 0)::numeric(14,2) as paid
           from church_pledges p where p.church_id = $1 and upper(coalesce(p.status, '')) = 'ACTIVE'`, base), {});
      g.pledges = { count: int(pledges.count), people: int(pledges.people), pledged: num(pledges.pledged), paid: num(pledges.paid) };
    }
    out.giving = g;

    // regular givers who have gone quiet: gave in 3+ different months of the year before the last 60 days, nothing since
    out.quietGivers = (await safe("quiet givers", () => db.any(
      `with gifts as (select ${GIVER} as k, ${DATE} as d, t.amount ${FROM_GIFTS} where ${GIFT} and ${NOT_TICKET} and ${DATE} >= $3::date - 425),
            regular as (select k, count(distinct date_trunc('month', d)) as months, sum(amount) / 12 as monthly
                          from gifts where k is not null and d < $3::date - 60 group by k having count(distinct date_trunc('month', d)) >= 3),
            quiet as (select r.* from regular r where not exists (select 1 from gifts g where g.k = r.k and g.d >= $3::date - 60))
       select q.k, q.monthly, m.id, m.full_name as name
         from quiet q left join members m on m.id::text = q.k and m.church_id = $1 and m.deleted_at is null
        order by q.monthly desc limit 100`, base), [])).map((r) => ({ id: r.id || null, name: r.name || "A giver without a Churpay account", monthly: Math.round(num(r.monthly)) }));
  }

  // ---------- finance ----------
  if (want.has("finance")) {
    const f = {};
    const six = addMonths(P.to, -5);
    f.months = (await safe("in and out", () => db.any(
      `with m as (select generate_series($6::date, date_trunc('month', $3::date)::date, interval '1 month')::date as s),
            gi as (select date_trunc('month', ${DATE})::date as mo, sum(coalesce(t.church_net_amount, t.amount)) as v ${FROM_GIFTS}
                    where ${GIFT} and ${DATE} >= $6::date and ${DATE} <= $3::date group by 1),
            oi as (select date_trunc('month', i.income_date)::date as mo, sum(i.amount) as v from church_income i
                    where i.church_id = $1 and i.income_date >= $6::date and i.income_date <= $3::date and ($5::uuid is null or i.campus_id = $5::uuid) group by 1),
            ex as (select date_trunc('month', e.expense_date)::date as mo, sum(e.amount) as v from church_expenses e
                    where e.church_id = $1 and ${sql.CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL} and ($5::uuid is null or e.campus_id = $5::uuid)
                      and e.expense_date >= $6::date and e.expense_date <= $3::date group by 1)
       select to_char(m.s, 'YYYY-MM') as month, coalesce(gi.v, 0) + coalesce(oi.v, 0) as income, coalesce(ex.v, 0) as expenses
         from m left join gi on gi.mo = m.s left join oi on oi.mo = m.s left join ex on ex.mo = m.s order by m.s`, [...base, six]), [])).map((r) => ({ month: r.month, income: num(r.income), expenses: num(r.expenses), surplus: num(r.income) - num(r.expenses) }));
    const bal = await safe("bank balance", () => db.any(
      `with m as (select (generate_series($6::date, date_trunc('month', $3::date)::date, interval '1 month') + interval '1 month - 1 day')::date as e),
            lines as (select bank_account_id, statement_date, statement_balance as balance, created_at from statement_import_rows where church_id = $1 and statement_balance is not null
                      union all select bank_account_id, statement_date, balance, created_at from statement_inbox_rows where church_id = $1 and balance is not null)
       select to_char(m.e, 'YYYY-MM') as month, to_char(max(x.d), 'YYYY-MM-DD') as as_of, sum(x.balance) as balance, count(x.balance)::int as accounts
         from m left join lateral (
           select distinct on (coalesce(l.bank_account_id::text, '-')) l.balance, l.statement_date as d
             from lines l where l.statement_date <= least(m.e, $3::date)
            order by coalesce(l.bank_account_id::text, '-'), l.statement_date desc, l.created_at desc) x on true
        group by m.e order by m.e`, [...base, trendFrom]), []);
    f.balances = bal.map((r) => ({ month: r.month, balance: r.accounts ? num(r.balance) : null, asOf: r.as_of }));
    const last = f.balances.filter((b) => b.balance != null).pop() || null;
    const spend = f.months.length ? f.months.reduce((a, r) => a + r.expenses, 0) / f.months.length : 0;
    f.reserves = last ? { balance: last.balance, asOf: last.asOf, months: spend ? Math.round((last.balance / spend) * 10) / 10 : null, monthlyCosts: Math.round(spend) } : null;
    const inbox = await safe("bank inbox", () => db.one(`select count(*)::int as n from statement_inbox_rows where church_id = $1 and upper(coalesce(status, '')) = 'NEW'`, base), { n: 0 });
    f.bankInbox = int(inbox.n);
    // budget against actual, like for like: spending only in the months that have a budget, up to the end of the period
    // (a church that budgets October only is not measured against seven months of spending)
    const budget = await safe("budget", () => db.any(
      `with b as (select lower(category) as k, min(category) as category, period_month as mo, sum(budget_amount) as budget from church_expense_budgets
                   where church_id = $1 and period_month between $6::date and $7::date and upper(coalesce(status, 'APPROVED')) <> 'DRAFT' group by 1, 3),
            e as (select lower(category) as k, date_trunc('month', expense_date)::date as mo, sum(amount) as spent from church_expenses
                   where church_id = $1 and expense_date between $6::date and $3::date and ${sql.CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL.replace(/\be\./g, "")}
                     and ($5::uuid is null or campus_id = $5::uuid) group by 1, 2)
       select min(b.category) as category, sum(b.budget) as year_budget,
              sum(b.budget) filter (where b.mo <= date_trunc('month', $3::date)) as budget_to_date,
              coalesce(sum(e.spent) filter (where b.mo <= date_trunc('month', $3::date)), 0) as spent,
              array_agg(coalesce(e.spent, 0) order by b.mo) filter (where b.mo <= date_trunc('month', $3::date)) as months
         from b left join e on e.k = b.k and e.mo = b.mo
        group by b.k having sum(b.budget) > 0 order by sum(b.budget) desc limit 12`, [...base, P.fyFrom, P.fyTo]), []);
    f.budget = { from: P.fyFrom, to: P.fyTo,
      lines: budget.map((r) => ({ category: r.category, budget: num(r.year_budget), toDate: num(r.budget_to_date), spent: num(r.spent),
        used: num(r.budget_to_date) ? Math.round((num(r.spent) / num(r.budget_to_date)) * 100) : null, months: (r.months || []).map(num) })) };
    out.finance = f;
  }

  // ---------- people ----------
  const PERSON = `m.church_id = $1 and m.deleted_at is null and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE')`;
  if (access.people) {
    const p = {};
    const counts = await safe("people counts", () => db.one(
      `select count(*)::int as everyone,
              count(*) filter (where ${sql.VISITOR_TAG_SQL("cp")})::int as visitors,
              count(*) filter (where coalesce(cp.join_date, m.created_at::date) between $2::date and $3::date)::int as new,
              (select count(*) from church_households h where h.church_id = $1 and upper(coalesce(h.status, 'ACTIVE')) not in ('ARCHIVED', 'DELETED', 'MERGED'))::int as households
         from members m left join church_member_profiles cp on cp.member_pk = m.id and cp.church_id = m.church_id
        where ${PERSON} and ($5::uuid is null or cp.campus_id = $5::uuid)`, base), {});
    p.everyone = int(counts.everyone); p.visitors = int(counts.visitors); p.members = p.everyone - p.visitors; p.new = int(counts.new); p.households = int(counts.households);
    p.months = (await safe("people by month", () => db.any(
      `with mo as (select generate_series($6::date, date_trunc('month', $3::date)::date, interval '1 month')::date as s)
       select to_char(mo.s, 'YYYY-MM') as month,
              (select count(*) from members m left join church_member_profiles cp on cp.member_pk = m.id and cp.church_id = m.church_id
                where m.church_id = $1 and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE') and ($5::uuid is null or cp.campus_id = $5::uuid)
                  and coalesce(cp.join_date, m.created_at::date) < mo.s + interval '1 month' and (m.deleted_at is null or m.deleted_at >= mo.s + interval '1 month'))::int as everyone,
              (select count(*) from members m left join church_member_profiles cp on cp.member_pk = m.id and cp.church_id = m.church_id
                where m.church_id = $1 and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE') and ($5::uuid is null or cp.campus_id = $5::uuid)
                  and date_trunc('month', coalesce(cp.join_date, m.created_at::date)) = mo.s)::int as joined,
              (select count(*) from members m where m.church_id = $1 and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE') and date_trunc('month', m.deleted_at) = mo.s)::int as left_
         from mo order by mo.s`, [...base, trendFrom]), [])).map((r) => ({ month: r.month, everyone: int(r.everyone), joined: int(r.joined), left: int(r.left_) }));
    if (want.has("people")) {
      const ages = await safe("ages", () => db.one(
        `select count(*) filter (where a < 13)::int as a0, count(*) filter (where a between 13 and 18)::int as a13, count(*) filter (where a between 19 and 35)::int as a19,
                count(*) filter (where a between 36 and 59)::int as a36, count(*) filter (where a >= 60)::int as a60,
                count(*) filter (where g = 'FEMALE')::int as women, count(*) filter (where g = 'MALE')::int as men
           from (select extract(year from age($3::date, m.date_of_birth))::int as a, upper(coalesce(cp.gender, '')) as g
                   from members m left join church_member_profiles cp on cp.member_pk = m.id and cp.church_id = m.church_id where ${PERSON}) x`, base), {});
      const kids = await safe("children", () => db.one(
        `select count(*) filter (where extract(year from age($3::date, c.date_of_birth)) < 13)::int as under13, count(distinct c.parent_member_pk)::int as families
           from church_household_children c where c.church_id = $1 and coalesce(c.active, true) and (c.child_member_pk is null)`, base), {});
      p.ages = [["0–12", int(ages.a0) + int(kids.under13)], ["13–18", int(ages.a13)], ["19–35", int(ages.a19)], ["36–59", int(ages.a36)], ["60+", int(ages.a60)]].map(([label, count]) => ({ label, count }));
      p.withBirthday = p.ages.reduce((a, x) => a + x.count, 0);
      p.women = int(ages.women); p.men = int(ages.men); p.families = int(kids.families);
      // first-timers from the twelve weeks that end four weeks before `to` (time to come back), followed to today
      const fFrom = addDays(P.to, -112), fTo = addDays(P.to, -28);
      const funnel = await safe("funnel", () => db.one(
        `with visits as (select c.member_pk, s.service_date::date as d from church_checkins c join church_services s on s.id = c.service_id where c.church_id = $1 and c.member_pk is not null),
              firsts as (select member_pk, min(d) as first from visits group by member_pk having min(d) between $6::date and $7::date),
              ft as (select f.* from firsts f join members m on m.id = f.member_pk and m.deleted_at is null
                       left join church_member_profiles cp on cp.member_pk = m.id and cp.church_id = $1
                      where coalesce(cp.join_date, m.created_at::date) >= f.first - 7)
         -- each step is a share of the one before: came back, then (of those) joined a group, then (of those) became members
         , steps as (select ft.member_pk,
                exists (select 1 from visits v where v.member_pk = ft.member_pk and v.d > ft.first) as back,
                exists (select 1 from church_group_members gm where gm.member_pk = ft.member_pk and gm.church_id = $1 and coalesce(gm.active, true)) as grouped,
                not exists (select 1 from church_member_profiles cp where cp.member_pk = ft.member_pk and cp.church_id = $1 and ${sql.VISITOR_TAG_SQL("cp")}) as member
           from ft)
         select count(*)::int as came, count(*) filter (where back)::int as back,
                count(*) filter (where back and grouped)::int as grouped, count(*) filter (where back and grouped and member)::int as joined
           from steps`, [...base, fFrom, fTo]), {});
      p.funnel = { from: fFrom, to: fTo, came: int(funnel.came), back: int(funnel.back), grouped: int(funnel.grouped), joined: int(funnel.joined) };
      const moments = await safe("moments", () => db.one(
        `select (select count(*) from church_followups where church_id = $1 and upper(followup_type) = 'NEW_CONVERTS' and created_at::date between $2::date and $3::date)::int as decisions,
                (select count(*) from church_followups where church_id = $1 and upper(followup_type) = 'NEW_CONVERTS' and created_at::date between $2::date and $3::date and completed_at is null and upper(coalesce(status, '')) not in ('DONE', 'COMPLETED', 'CLOSED'))::int as decisions_open,
                (select count(*) from church_testimonies where church_id = $1 and created_at::date between $2::date and $3::date)::int as testimonies,
                (select count(*) from church_testimonies where church_id = $1 and created_at::date between $2::date and $3::date and service_id is not null)::int as testimonies_shared,
                (select count(*) from church_prayer_requests where church_id = $1 and created_at::date between $2::date and $3::date)::int as prayers,
                (select count(*) from church_prayer_requests where church_id = $1 and created_at::date between $2::date and $3::date and (closed_at is not null or upper(coalesce(status, '')) in ('PRAYED', 'ANSWERED', 'CLOSED')))::int as prayed`, base), {});
      p.moments = { decisions: int(moments.decisions), decisionsOpen: int(moments.decisions_open), testimonies: int(moments.testimonies), testimoniesShared: int(moments.testimonies_shared), prayers: int(moments.prayers), prayed: int(moments.prayed) };
    }
    out.people = p;
  }

  // ---------- services (attendance) ----------
  if (access.people) {
    const s = {};
    const weekFrom = addDays(P.to, -7 * 12 + 1);
    // a service's attendance is the headcount the team typed, or the people checked in, whichever is larger;
    // children the same: the children typed in the headcount, or the children checked in (founder 2026-12-11)
    const rows = await safe("attendance", () => db.any(
      `select s.id, s.service_name as name, to_char(s.service_date, 'YYYY-MM-DD') as d, coalesce(s.is_online, false) as online, to_char(s.starts_at at time zone 'Africa/Johannesburg', 'HH24:MI') as at,
              greatest(coalesce((select max(ar.total_attendance) from church_attendance_records ar where ar.service_id = s.id), 0),
                       (select count(distinct c.member_pk) from church_checkins c where c.service_id = s.id and c.church_id = $1)) as people,
              (select count(*) from church_service_stream_checkins x where x.service_id = s.id) as stream,
              greatest(coalesce((select max(ar.children_count) from church_attendance_records ar where ar.service_id = s.id), 0),
                       (select count(distinct coalesce(cc.household_child_id::text, cc.id::text)) from church_children_checkins cc where cc.service_id = s.id)) as children
         from church_services s
        where s.church_id = $1 and s.service_date between $6::date and $3::date and ($5::uuid is null or s.campus_id = $5::uuid)
        order by s.service_date, s.starts_at`, [...base, weekFrom]), []);
    const firsts = await safe("first-timers", () => db.any(
      `select to_char(date_trunc('week', f.first + 1)::date - 1, 'YYYY-MM-DD') as w, count(*)::int as n from (
         select c.member_pk, min(s.service_date::date) as first from church_checkins c join church_services s on s.id = c.service_id
          where c.church_id = $1 and c.member_pk is not null group by c.member_pk) f
        where f.first between $6::date and $3::date group by 1`, [...base, weekFrom]), []);
    const weekOf = (d) => { const x = new Date(`${String(d).slice(0, 10)}T12:00:00Z`); x.setUTCDate(x.getUTCDate() - x.getUTCDay()); return iso(x); };
    const weeks = []; for (let i = 0; i < 12; i++) weeks.push(addDays(weekOf(weekFrom), i * 7));
    const names = {}; rows.filter((r) => !r.online).forEach((r) => { const k = r.at ? `${r.at} ${r.name}` : r.name; names[k] = (names[k] || 0) + int(r.people); });
    const top = Object.keys(names).sort((a, b) => names[b] - names[a]).slice(0, 3);
    const series = top.map((k) => ({ name: k, values: weeks.map(() => 0) }));
    const other = { name: "Other services", values: weeks.map(() => 0) }, online = { name: "Online", values: weeks.map(() => 0) }, kids = { name: "Children", values: weeks.map(() => 0) };
    const inPerson = weeks.map(() => 0);
    rows.forEach((r) => {
      const i = weeks.indexOf(weekOf(r.d)); if (i < 0) return;
      if (r.online) online.values[i] += int(r.people) + int(r.stream);
      else { const k = r.at ? `${r.at} ${r.name}` : r.name; const sv = series.find((x) => x.name === k) || other; sv.values[i] += int(r.people); inPerson[i] += int(r.people); }
      kids.values[i] += int(r.children);
    });
    s.weeks = weeks;
    s.byService = [...series, ...(other.values.some(Boolean) ? [other] : []), ...(online.values.some(Boolean) ? [online] : []), ...(kids.values.some(Boolean) ? [kids] : [])];
    s.inPerson = inPerson;
    s.firstTimers = weeks.map((w) => int((firsts.find((f) => f.w === w) || {}).n));
    const held = inPerson.filter((v) => v > 0);
    s.average = held.length ? Math.round(held.reduce((a, v) => a + v, 0) / held.length) : 0;
    const prevRows = await safe("attendance before", () => db.one(
      `select avg(w)::numeric as a from (select date_trunc('week', s.service_date + 1) as wk, sum(greatest(coalesce((select max(ar.total_attendance) from church_attendance_records ar where ar.service_id = s.id), 0),
                (select count(distinct c.member_pk) from church_checkins c where c.service_id = s.id))) as w
           from church_services s where s.church_id = $1 and not coalesce(s.is_online, false) and s.service_date between $6::date and $7::date and ($5::uuid is null or s.campus_id = $5::uuid) group by 1) x where w > 0`,
      [...base, addDays(weekFrom, -84), addDays(weekFrom, -1)]), {});
    s.change = pct(s.average, Math.round(num(prevRows.a)));
    s.onlineAverage = online.values.filter(Boolean).length ? Math.round(online.values.reduce((a, v) => a + v, 0) / online.values.filter(Boolean).length) : 0;
    // the last Sunday (or last service day) up to `to`
    const lastDay = rows.filter((r) => int(r.people) + int(r.stream) + int(r.children) > 0).map((r) => r.d).pop() || null;
    if (lastDay) {
      const day = rows.filter((r) => r.d === lastDay);
      const methods = await safe("methods", () => db.any(
        `select upper(coalesce(c.method, 'TAP')) as method, count(*)::int as n from church_checkins c join church_services s on s.id = c.service_id
          where c.church_id = $1 and s.service_date = $6::date group by 1 order by 2 desc`, [...base, lastDay]), []);
      s.lastSunday = { date: lastDay, inPerson: day.filter((r) => !r.online).reduce((a, r) => a + int(r.people), 0), online: day.filter((r) => r.online).reduce((a, r) => a + int(r.people) + int(r.stream), 0) + day.filter((r) => !r.online).reduce((a, r) => a + int(r.stream), 0),
        children: day.reduce((a, r) => a + int(r.children), 0), firstTimers: s.firstTimers[weeks.indexOf(weekOf(lastDay))] || 0, methods: methods.map((m) => ({ method: m.method, count: int(m.n) })) };
    }
    const apologies = await safe("apologies", () => db.any(
      `select coalesce(nullif(trim(a.reason), ''), 'Other') as reason, count(*)::int as n from church_apologies a
        where a.church_id = $1 and a.created_at::date between $2::date and $3::date group by 1 order by 2 desc limit 6`, base), []);
    s.apologies = apologies.map((a) => ({ reason: a.reason, count: int(a.n) }));
    // members who came most weeks, then missed the last four. Only while the church still checks people in: a church that
    // went over to typed headcounts would otherwise "lose" everyone (seen on production 2026-10-21).
    const recent = await safe("check-ins lately", () => db.one(
      `select count(distinct (c.member_pk, s.service_date)) filter (where s.service_date >= $3::date - 27)::numeric / 4 as last4,
              count(distinct date_trunc('week', s.service_date + 1)) filter (where s.service_date >= $3::date - 27)::int as weeks4,
              count(distinct (c.member_pk, s.service_date)) filter (where s.service_date < $3::date - 27)::numeric / 8 as weekly
         from church_checkins c join church_services s on s.id = c.service_id
        where c.church_id = $1 and c.member_pk is not null and s.service_date between $3::date - 83 and $3::date and not coalesce(s.is_online, false)`, base), {});
    s.checkingIn = num(recent.weekly) > 0 && int(recent.weeks4) >= 3 && num(recent.last4) >= num(recent.weekly) * 0.5;
    s.missed = !s.checkingIn ? [] : (await safe("missed", () => db.any(
      `with v as (select distinct c.member_pk, s.service_date::date as d from church_checkins c join church_services s on s.id = c.service_id
                   where c.church_id = $1 and c.member_pk is not null and s.service_date between $3::date - 112 and $3::date and not coalesce(s.is_online, false)),
            reg as (select member_pk from v where d < $3::date - 27 group by member_pk having count(distinct date_trunc('week', d + 1)) >= 6)
       select m.id, m.full_name as name,
              exists (select 1 from church_group_members gm where gm.member_pk = m.id and gm.church_id = $1 and coalesce(gm.active, true)) as in_group
         from reg r join members m on m.id = r.member_pk and m.deleted_at is null
        where not exists (select 1 from v where v.member_pk = r.member_pk and v.d >= $3::date - 27)
        order by m.full_name limit 150`, base), [])).map((r) => ({ id: r.id, name: r.name, inGroup: r.in_group === true }));
    if (want.has("services") || want.has("overview")) out.services = s;
  }

  // ---------- groups and serving ----------
  if (want.has("ministry")) {
    const mi = {};
    const leaderOnly = access.leader && leaderPk;
    const gFrom = addDays(P.to, -55);
    const groups = await safe("groups", () => db.any(
      `select g.id, g.name,
              (select count(*) from church_group_members gm where gm.group_id = g.id and coalesce(gm.active, true))::int as members,
              (select count(*) from church_group_meetings mt where mt.group_id = g.id and mt.meeting_date between $6::date and $3::date)::int as meetings,
              (select count(*) from church_group_attendance a join church_group_meetings mt on mt.id = a.meeting_id where a.group_id = g.id and mt.meeting_date between $6::date and $3::date and upper(a.status) = 'PRESENT')::int as present,
              (select count(*) from church_group_attendance a join church_group_meetings mt on mt.id = a.meeting_id where a.group_id = g.id and mt.meeting_date between $6::date and $3::date)::int as marked,
              (select array_agg(coalesce(x.n, 0) order by wk.w) from generate_series(0, 7) wk(w)
                 left join lateral (select count(*) as n from church_group_attendance a join church_group_meetings mt on mt.id = a.meeting_id
                                     where a.group_id = g.id and upper(a.status) = 'PRESENT' and mt.meeting_date between $6::date + wk.w * 7 and $6::date + wk.w * 7 + 6) x on true) as weekly
         from church_groups g
        where g.church_id = $1 and coalesce(g.active, true)
          and ($7::uuid is null or g.leader_member_pk = $7::uuid or exists (select 1 from church_group_members gm where gm.group_id = g.id and gm.member_pk = $7::uuid and upper(coalesce(gm.member_role, '')) in ('LEADER', 'ASSISTANT') and coalesce(gm.active, true)))
        order by 3 desc, g.name limit 40`, [...base, gFrom, leaderOnly ? leaderPk : null]), []);
    mi.groups = groups.map((g) => {
      const w = (g.weekly || []).map(int); const a = w.slice(0, 4).reduce((x, y) => x + y, 0), b = w.slice(4).reduce((x, y) => x + y, 0);
      return { id: g.id, name: g.name, members: int(g.members), meetings: int(g.meetings), rate: int(g.marked) ? Math.round((int(g.present) / int(g.marked)) * 100) : null, weekly: w,
        trend: !a && !b ? "quiet" : b > a * 1.15 ? "up" : b < a * 0.85 ? "down" : "steady" };
    });
    if (!leaderOnly) {
      const windows = []; for (let i = 5; i >= 0; i--) windows.push(addDays(addMonths(P.to, -i), 0));
      mi.connected = (await safe("connected", () => db.any(
        `select to_char(e, 'YYYY-MM-DD') as end_, (select count(*) from (select c.member_pk from church_checkins c join church_services s on s.id = c.service_id
                 where c.church_id = $1 and c.member_pk is not null and s.service_date between e - 55 and e and not coalesce(s.is_online, false)
                 group by c.member_pk having count(distinct s.service_date) >= 3) r)::int as regulars,
                (select count(*) from (select c.member_pk from church_checkins c join church_services s on s.id = c.service_id
                 where c.church_id = $1 and c.member_pk is not null and s.service_date between e - 55 and e and not coalesce(s.is_online, false)
                 group by c.member_pk having count(distinct s.service_date) >= 3) r
                 where exists (select 1 from church_group_members gm where gm.member_pk = r.member_pk and gm.church_id = $1 and coalesce(gm.active, true) and coalesce(gm.joined_on, gm.created_at::date) <= e)
                    or exists (select 1 from ministry_schedule_assignments sa join ministry_schedules ms on ms.id = sa.schedule_id
                                where sa.member_pk = r.member_pk and sa.church_id = $1 and ms.schedule_date between e - 55 and e))::int as connected
           from unnest($6::date[]) e order by e`, [...base, windows]), [])).map((r) => ({ month: String(r.end_).slice(0, 7), regulars: int(r.regulars), connected: int(r.connected), share: int(r.regulars) ? Math.round((int(r.connected) / int(r.regulars)) * 100) : null }));
      const vol = await safe("volunteers", () => db.one(
        `with a as (select sa.member_pk, upper(coalesce(sa.status, '')) as st, ms.schedule_date as d from ministry_schedule_assignments sa join ministry_schedules ms on ms.id = sa.schedule_id
                     where sa.church_id = $1 and ms.schedule_date between $2::date and $3::date),
              sundays as (select count(distinct d) as n from a)
         select count(distinct member_pk)::int as serving, count(*) filter (where st = 'CONFIRMED' or st = 'SERVED')::int as yes,
                count(*) filter (where st = 'DECLINED')::int as no, count(*)::int as asked, (select n from sundays)::int as days,
                (select count(*) from (select member_pk from a where st <> 'DECLINED' group by member_pk having count(distinct d) >= greatest(4, (select n from sundays))) x)::int as every
           from a`, base), {});
      mi.volunteers = { serving: int(vol.serving), yes: int(vol.yes), no: int(vol.no), asked: int(vol.asked), days: int(vol.days), everyWeek: int(vol.every),
        yesRate: int(vol.yes) + int(vol.no) ? Math.round((int(vol.yes) / (int(vol.yes) + int(vol.no))) * 100) : null };
    }
    out.ministry = mi;
  }

  // ---------- what needs the pastor's eye ----------
  const eye = [];
  if (out.quietGivers) eye.push({ key: "quiet", count: out.quietGivers.length, monthly: out.quietGivers.reduce((a, x) => a + x.monthly, 0), people: out.quietGivers.slice(0, 60) });
  if (out.services?.missed && out.services.checkingIn) eye.push({ key: "missed", count: out.services.missed.length, inGroup: out.services.missed.filter((x) => x.inGroup).length, people: out.services.missed.slice(0, 60) });
  if (out.people?.funnel) eye.push({ key: "returned", came: out.people.funnel.came, back: out.people.funnel.back });
  const lines = (out.finance?.budget?.lines || []).filter((x) => x.toDate > 0);
  if (lines.length) {
    const tb = lines.reduce((a, x) => a + x.toDate, 0), ts = lines.reduce((a, x) => a + x.spent, 0);
    const worst = lines.filter((x) => x.used > 110).sort((x, y) => y.used - x.used)[0] || null;
    eye.push({ key: "budget", used: tb ? Math.round((ts / tb) * 100) : 0, worst });
  }
  if (out.ministry?.volunteers?.everyWeek) eye.push({ key: "volunteers", count: out.ministry.volunteers.everyWeek });
  out.attention = eye;
  if (!want.has("services") && out.services) { const { weeks, inPerson, firstTimers, average, change, onlineAverage } = out.services; out.services = { weeks, inPerson, firstTimers, average, change, onlineAverage }; }
  return out;
}

// The same fragments routes.payments.js uses for Finance (tests/pastor-reports.unit.test.mjs keeps them identical), so the
// 1st's email job can build a report without loading the whole payments router.
const TX_BASE_STATUS_EXPR =
  "coalesce(pi.status, case when t.provider in ('payfast','simulated','manual') then 'PAID' when t.provider is null then 'PAID' else t.provider end)";
const PI_NOTE_TYPE_TEXT_SQL =
  "nullif((regexp_match(coalesce(pi.notes, ''), '\"type\"\\s*:\\s*\"([A-Za-z_]+)\"'))[1], '')";
const PI_SOURCE_TEXT_SQL = `coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), ${PI_NOTE_TYPE_TEXT_SQL}, 'DIRECT_APP')`;
const VISITOR_PROFILE_TAG_FILTER_SQL =
  "exists (select 1 from jsonb_array_elements_text(coalesce(%PROFILE_ALIAS%.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[]))";
export const REPORT_SQL = Object.freeze({
  TX_BASE_STATUS_EXPR,
  TX_EFFECTIVE_DATE_SQL: "coalesce(pi.service_date::date, t.created_at::date)",
  PI_SOURCE_UPPER_SQL: `upper(${PI_SOURCE_TEXT_SQL})`,
  CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL:
    "(coalesce(e.status,'ACTIVE') in ('ACTIVE','APPROVED') or (upper(coalesce(e.status,'')) = 'PENDING' and upper(coalesce(e.reconciliation_status,'')) = 'CLEARED'))",
  VISITOR_TAG_SQL: (alias) => VISITOR_PROFILE_TAG_FILTER_SQL.replace(/%PROFILE_ALIAS%/g, alias),
});

/** The plain words for a check-in method or a giving method. */
export const METHOD_LABELS = { app: "App", web: "Card on the web", cash: "Cash", eft: "EFT", qr: "QR at the door", office: "Recorded by the office" };
export const CHECKIN_LABELS = { TAP: "App", QR: "QR code", USHER: "Usher", KIOSK: "Door tablet", DOOR: "Door tablet", ONLINE: "Online", MANUAL: "Office" };
