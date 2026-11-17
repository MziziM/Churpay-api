// The year's budget: Finance › Budget › Year in the portal (public/admin/beta-budget-year.js). Sums in budget-year.js.
// Founder 2026-11-18: "how budget should work for organizations, is our budget budgeting?" then "build all".
import express from "express";
import { fyStartFor, monthsOf, monthIndex, readMonths, sameMonths, readLine, readTotals, monthlyCategoryRows, money, previousFy, EXPENSE_COUNTS_SQL } from "./budget-year.js";
import { listFinanceCategories } from "./bank-inbox.js";
import { listChurchBranches } from "./church-branches.js";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const clean = (v, max = 500) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const EDIT_ROLES = new Set(["admin", "finance", "accountant", "super"]);
const APPROVE_ROLES = new Set(["admin", "super"]);
const todayIso = () => new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10); // South African day

export function createBudgetYearRouter({ db, requireStaff, gates = [], sql }) {
  const r = express.Router();
  const church = (req) => req.user.church_id || req.user.churchId;
  const role = (req) => String(req.user?.role || "").toLowerCase();
  const wrap = (fn, { edit = false, approve = false } = {}) => async (req, res) => {
    try {
      if (!church(req)) throw fail(400, "Sign in to a church first.");
      const who = role(req);
      if (approve && !APPROVE_ROLES.has(who)) throw fail(403, "Only the church admin can approve the budget.");
      if (edit && !EDIT_ROLES.has(who)) throw fail(403, "Only the church admin or finance team can change the budget.");
      if (!edit && !approve && !EDIT_ROLES.has(who) && who !== "pastor") throw fail(403, "Only the church admin, finance team or pastor can see the budget.");
      await fn(req, res);
    } catch (e) {
      const status = e.status || (e.code === "42P01" || e.code === "42703" ? 503 : 500);
      if (status === 500) console.error("[budget-year]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete that. Please try again." : status === 503 ? "The year's budget is not available yet. Run migrations and retry." : e.message, code: e.code || undefined });
    }
  };

  const startMonthOf = async (t, churchId) => Number((await t.oneOrNone("select fy_start_month from church_budget_settings where church_id=$1", [churchId]))?.fy_start_month || 1);
  // the year asked for (?fy=YYYY-MM, its first month) or the one today falls in
  const yearOf = async (t, churchId, asked) => {
    const startMonth = await startMonthOf(t, churchId);
    const want = /^\d{4}-\d{2}$/.test(String(asked || "")) ? `${asked}-01` : "";
    const fyStart = want && Number(want.slice(5, 7)) === startMonth ? want : fyStartFor(want || todayIso(), startMonth);
    return { startMonth, fyStart };
  };

  const lineRows = (t, churchId, fyStart) => t.manyOrNone(
    `select l.id, l.kind, l.category, l.fund_id as "fundId", f.name as "fundName", l.ministry_id as "ministryId", mi.name as "ministryName",
            l.campus_id as "campusId", l.months::float8[] as months, l.original_months::float8[] as "originalMonths", l.status, l.notes,
            l.approved_at as "approvedAt", l.updated_at as "updatedAt"
       from church_budget_lines l
       left join funds f on f.id = l.fund_id
       left join church_ministries mi on mi.id = l.ministry_id
      where l.church_id = $1 and l.fy_start = $2::date
      order by l.kind desc, lower(l.category), mi.name nulls first`,
    [churchId, fyStart]
  );

  // What really happened in the year, by month: spending by category, ministry and branch; giving by fund and
  // branch; other income by category and branch. The same counting rules as the Finance totals.
  const actuals = async (t, churchId, fyStart) => {
    const months = monthsOf(fyStart);
    const to = `${months[11]}-31`;
    const [spent, given, other] = await Promise.all([
      t.manyOrNone(
        `select to_char(e.expense_date, 'YYYY-MM') as month, lower(trim(coalesce(nullif(trim(e.category), ''), 'Uncategorised'))) as category,
                e.ministry_id as "ministryId", e.campus_id as "campusId", coalesce(sum(e.amount),0)::float8 as amount
           from church_expenses e
          where e.church_id = $1 and ${sql.CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL}
            and e.expense_date >= $2::date and to_char(e.expense_date, 'YYYY-MM') <= $3
          group by 1, 2, 3, 4`,
        [churchId, fyStart, months[11]]
      ),
      t.manyOrNone(
        `select to_char((${sql.TX_EFFECTIVE_DATE_SQL})::date, 'YYYY-MM') as month, t.fund_id as "fundId", t.campus_id as "campusId", coalesce(sum(t.amount),0)::float8 as amount
           from transactions t
           left join payment_intents pi on pi.id = t.payment_intent_id
          where t.church_id = $1 and ${sql.TX_STATUS_EXPR} = any($2) and ${sql.NON_TICKET_INTENT_SQL}
            and ${sql.TX_EFFECTIVE_DATE_SQL} >= $3::date and to_char((${sql.TX_EFFECTIVE_DATE_SQL})::date, 'YYYY-MM') <= $4
          group by 1, 2, 3`,
        [churchId, sql.STATEMENT_DEFAULT_STATUSES, fyStart, months[11]]
      ),
      t.manyOrNone(
        `select to_char(income_date, 'YYYY-MM') as month, lower(trim(coalesce(nullif(trim(category), ''), 'Other income'))) as category,
                campus_id as "campusId", coalesce(sum(amount),0)::float8 as amount
           from church_income where church_id = $1 and income_date >= $2::date and to_char(income_date, 'YYYY-MM') <= $3
          group by 1, 2, 3`,
        [churchId, fyStart, months[11]]
      ),
    ]);
    void to;
    return { months, spent, given, other };
  };

  const view = async (t, churchId, asked) => {
    const { startMonth, fyStart } = await yearOf(t, churchId, asked);
    const [rows, acts, branches, funds, ministries, cats, revisions] = await Promise.all([
      lineRows(t, churchId, fyStart),
      actuals(t, churchId, fyStart),
      listChurchBranches(churchId, { includeInactive: true }),
      t.manyOrNone("select id, name from funds where church_id=$1 and coalesce(active, true) = true order by name", [churchId]),
      t.manyOrNone("select id, name from church_ministries where church_id=$1 and active = true order by name", [churchId]),
      listFinanceCategories(t, churchId),
      t.manyOrNone(
        `select v.id, v.kind, v.label, v.old_months::float8[] as "oldMonths", v.new_months::float8[] as "newMonths", v.reason, v.changed_at as "changedAt", m.full_name as "byName"
           from church_budget_revisions v left join members m on m.id = v.changed_by
          where v.church_id=$1 and v.fy_start=$2::date order by v.changed_at desc limit 50`,
        [churchId, fyStart]
      ),
    ]);
    const months = acts.months;
    const idx = monthIndex(fyStart, todayIso());
    // last year's lines can be copied in while this year has none of its own
    const previousYearLines = rows.length ? 0 : Number((await t.one("select count(*)::int as n from church_budget_lines where church_id=$1 and fy_start=$2::date", [churchId, previousFy(fyStart)])).n);
    const main = branches.find((b) => b.isMain) || null;
    // money without a branch counts at the main branch, as everywhere else
    const branchOf = (id) => (id && branches.some((b) => b.id === id) ? id : main?.id || null);
    const series = (list, keep) => {
      const out = Array.from({ length: 12 }, () => 0);
      list.forEach((x) => { const i = months.indexOf(x.month); if (i >= 0 && keep(x)) out[i] += Number(x.amount); });
      return out.map(money);
    };
    const lines = rows.map((l) => {
      const inBranch = (x) => !l.campusId || branchOf(x.campusId) === l.campusId;
      const cat = String(l.category).trim().toLowerCase();
      const actualMonths = l.kind === "EXPENSE"
        ? series(acts.spent, (x) => x.category === cat && inBranch(x) && (!l.ministryId || x.ministryId === l.ministryId))
        : l.fundId
          ? series(acts.given, (x) => x.fundId === l.fundId && inBranch(x))
          : series(acts.other, (x) => x.category === cat && inBranch(x));
      const branch = l.campusId ? branches.find((b) => b.id === l.campusId) : null;
      return { ...l, branchName: branch?.name || null, actualMonths, ...readLine({ kind: l.kind, months: l.months, originalMonths: l.originalMonths, actualMonths }, idx) };
    });
    const all = () => true;
    const incomeActual = series(acts.given, all).map((v, i) => money(v + series(acts.other, all)[i]));
    const income = readTotals("INCOME", lines.filter((l) => l.kind === "INCOME"), incomeActual, idx);
    const expense = readTotals("EXPENSE", lines.filter((l) => l.kind === "EXPENSE"), series(acts.spent, all), idx);
    // what happened outside the budget: spending in a category with no line, giving to a fund with no line, other
    // income of a kind with no line. Shown as its own row so the totals can be followed.
    const outCats = new Set(lines.filter((l) => l.kind === "EXPENSE").map((l) => String(l.category).trim().toLowerCase()));
    const inFunds = new Set(lines.filter((l) => l.kind === "INCOME" && l.fundId).map((l) => l.fundId));
    const inCats = new Set(lines.filter((l) => l.kind === "INCOME" && !l.fundId).map((l) => String(l.category).trim().toLowerCase()));
    const toDate = (list) => money(list.slice(0, Math.max(0, idx + 1)).reduce((t, v) => t + v, 0));
    expense.unbudgetedToDate = toDate(series(acts.spent, (x) => !outCats.has(x.category)));
    income.unbudgetedToDate = money(toDate(series(acts.given, (x) => !inFunds.has(x.fundId))) + toDate(series(acts.other, (x) => !inCats.has(x.category))));
    const drafts = lines.filter((l) => l.status === "DRAFT").length;
    return {
      ok: true,
      fyStart,
      fyStartMonth: startMonth,
      months,
      monthIndex: idx,
      status: !lines.length ? "EMPTY" : drafts ? "DRAFT" : "APPROVED",
      draftCount: drafts,
      previousYearLines,
      lines,
      totals: {
        income,
        expense,
        surplusBudget: money(income.budgetYear - expense.budgetYear),
        surplusToDate: money(income.actualToDate - expense.actualToDate),
        surplusForecast: money(income.forecast - expense.forecast),
      },
      revisions,
      choices: {
        expenseCategories: cats.filter((c) => c.kind === "EXPENSE" && c.active !== false).map((c) => c.name),
        incomeCategories: cats.filter((c) => c.kind === "INCOME" && c.active !== false).map((c) => c.name),
        funds,
        ministries,
        branches: branches.filter((b) => b.status === "ACTIVE").map((b) => ({ id: b.id, name: b.name, isMain: b.isMain })),
      },
    };
  };

  // The monthly page, Purchase's "left this month" and the pastor's reports read one whole-church line a category
  // a month. Once a year's budget exists those lines are its sums, so the two can never disagree.
  const syncMonthly = async (t, churchId, fyStart, actorId) => {
    const rows = await lineRows(t, churchId, fyStart);
    const months = monthsOf(fyStart);
    const wanted = monthlyCategoryRows(rows);
    for (const row of wanted) {
      for (let i = 0; i < 12; i += 1) {
        await t.none(
          `insert into church_expense_budgets (church_id, period_month, category, budget_amount, notes, created_by, status, source, approved_by, approved_at)
           values ($1, $2::date, $3, $4, 'From the year''s budget', $5, $6, 'YEAR_BUDGET', $7, $8)
           on conflict (church_id, period_month, lower(category)) do update
             set budget_amount = excluded.budget_amount, status = excluded.status, source = 'YEAR_BUDGET',
                 approved_by = excluded.approved_by, approved_at = excluded.approved_at, updated_at = now()`,
          [churchId, `${months[i]}-01`, row.category, row.months[i], actorId, row.approved ? "APPROVED" : "DRAFT", row.approved ? actorId : null, row.approved ? new Date() : null]
        );
      }
    }
    // a category that left the year's budget leaves the months it had filled
    await t.none(
      `delete from church_expense_budgets
        where church_id=$1 and source='YEAR_BUDGET' and period_month >= $2::date and period_month <= $3::date
          and not (lower(category) = any($4::text[]))`,
      [churchId, fyStart, `${months[11]}-01`, wanted.map((w) => w.category.toLowerCase())]
    );
  };

  r.get("/admin/budgets/year", requireStaff, ...gates, wrap(async (req, res) => {
    res.json(await view(db, church(req), req.query?.fy));
  }));

  r.put("/admin/budgets/year/settings", requireStaff, ...gates, wrap(async (req, res) => {
    const m = Number.parseInt(req.body?.fyStartMonth, 10);
    if (!(m >= 1 && m <= 12)) throw fail(422, "Choose the month your financial year starts in.");
    await db.none(
      `insert into church_budget_settings (church_id, fy_start_month, updated_by) values ($1,$2,$3)
       on conflict (church_id) do update set fy_start_month = excluded.fy_start_month, updated_by = excluded.updated_by, updated_at = now()`,
      [church(req), m, req.user.id]
    );
    res.json(await view(db, church(req), null));
  }, { edit: true }));

  // Add a line or change one. A draft changes freely. An approved line changes only with a reason, which is kept
  // as a revision; what the board approved stays beside it.
  r.put("/admin/budgets/year/line", requireStaff, ...gates, wrap(async (req, res) => {
    const churchId = church(req);
    const body = req.body || {};
    const months = readMonths(body);
    if (!months) throw fail(422, "Enter the year's amount, or an amount for each of the twelve months.");
    const out = await db.tx(async (t) => {
      const { fyStart } = await yearOf(t, churchId, body.fy);
      if (UUID.test(String(body.id || ""))) {
        const line = await t.oneOrNone(`select id, kind, category, status, ministry_id, campus_id, months::float8[] as m, to_char(fy_start, 'YYYY-MM-DD') as fy from church_budget_lines where id=$1 and church_id=$2 for update`, [body.id, churchId]);
        if (!line) throw fail(404, "That budget line was not found.");
        const fy = line.fy;
        if (sameMonths(line.m, months)) return view(t, churchId, fy.slice(0, 7));
        if (line.status === "APPROVED") {
          const reason = clean(body.reason, 400);
          if (!reason) throw fail(422, "Say why the approved budget is changing. The reason is kept with the change.");
          const names = await t.oneOrNone(
            `select (select name from church_ministries where id=$1) as ministry, (select name from church_campuses where id=$2) as branch`,
            [line.ministry_id, line.campus_id]
          ).catch(() => null);
          await t.none(
            `insert into church_budget_revisions (church_id, line_id, fy_start, kind, label, old_months, new_months, reason, changed_by)
             values ($1,$2,$3::date,$4,$5,$6::numeric[],$7::numeric[],$8,$9)`,
            [churchId, line.id, fy, line.kind, [line.category, names?.ministry, names?.branch].filter(Boolean).join(" · "), line.m, months, reason, req.user.id]
          );
        }
        await t.none(`update church_budget_lines set months=$3::numeric[], notes=coalesce(nullif($4,''), notes), updated_by=$5, updated_at=now() where id=$1 and church_id=$2`, [line.id, churchId, months, clean(body.notes, 500), req.user.id]);
        await syncMonthly(t, churchId, fy, req.user.id);
        return view(t, churchId, fy.slice(0, 7));
      }
      const kind = String(body.kind || "").toUpperCase() === "INCOME" ? "INCOME" : "EXPENSE";
      let fund = null;
      if (kind === "INCOME" && UUID.test(String(body.fundId || ""))) {
        fund = await t.oneOrNone("select id, name from funds where id=$1 and church_id=$2", [body.fundId, churchId]);
        if (!fund) throw fail(422, "Choose one of the church's funds.");
      }
      const category = fund ? fund.name : clean(body.category, 120);
      if (!category) throw fail(422, kind === "INCOME" ? "Choose a fund or a kind of income." : "Choose a category.");
      let ministryId = null;
      if (kind === "EXPENSE" && UUID.test(String(body.ministryId || ""))) {
        if (!(await t.oneOrNone("select 1 from church_ministries where id=$1 and church_id=$2", [body.ministryId, churchId]))) throw fail(422, "Choose one of the church's ministries.");
        ministryId = body.ministryId;
      }
      let campusId = null;
      if (UUID.test(String(body.campusId || ""))) {
        const branches = await listChurchBranches(churchId, { includeInactive: true });
        if (!branches.some((b) => b.id === body.campusId)) throw fail(422, "Choose one of the church's branches.");
        campusId = body.campusId;
      }
      try {
        await t.none(
          `insert into church_budget_lines (church_id, fy_start, kind, category, fund_id, ministry_id, campus_id, months, notes, created_by, updated_by)
           values ($1,$2::date,$3,$4,$5,$6,$7,$8::numeric[],nullif($9,''),$10,$10)`,
          [churchId, fyStart, kind, category, fund?.id || null, ministryId, campusId, months, clean(body.notes, 500), req.user.id]
        );
      } catch (e) {
        if (e?.code === "23505") throw fail(422, "That line is already in this year's budget. Change it there.");
        throw e;
      }
      await syncMonthly(t, churchId, fyStart, req.user.id);
      return view(t, churchId, fyStart.slice(0, 7));
    });
    res.json(out);
  }, { edit: true }));

  // Only a draft line can be taken out. An approved one is revised (to nothing, if need be), so the trail is kept.
  r.delete("/admin/budgets/year/line/:id", requireStaff, ...gates, wrap(async (req, res) => {
    const churchId = church(req);
    if (!UUID.test(String(req.params.id))) throw fail(404, "That budget line was not found.");
    const out = await db.tx(async (t) => {
      const line = await t.oneOrNone(`select id, status, to_char(fy_start, 'YYYY-MM-DD') as fy from church_budget_lines where id=$1 and church_id=$2 for update`, [req.params.id, churchId]);
      if (!line) throw fail(404, "That budget line was not found.");
      if (line.status === "APPROVED") throw fail(422, "This line is approved. Change its amounts instead; the change is kept as a revision.");
      await t.none("delete from church_budget_lines where id=$1 and church_id=$2", [line.id, churchId]);
      await syncMonthly(t, churchId, line.fy, req.user.id);
      return view(t, churchId, line.fy.slice(0, 7));
    });
    res.json(out);
  }, { edit: true }));

  // Start a year from the one before: every line of last year comes in as a draft with last year's (revised) amounts.
  r.post("/admin/budgets/year/copy", requireStaff, ...gates, wrap(async (req, res) => {
    const churchId = church(req);
    const out = await db.tx(async (t) => {
      const { fyStart } = await yearOf(t, churchId, req.body?.fy);
      const done = await t.result(
        `insert into church_budget_lines (church_id, fy_start, kind, category, fund_id, ministry_id, campus_id, months, notes, created_by, updated_by)
         select church_id, $2::date, kind, category, fund_id, ministry_id, campus_id, months, notes, $4, $4
           from church_budget_lines where church_id=$1 and fy_start=$3::date
         on conflict do nothing`,
        [churchId, fyStart, previousFy(fyStart), req.user.id]
      );
      if (!done.rowCount) {
        const had = Number((await t.one("select count(*)::int as n from church_budget_lines where church_id=$1 and fy_start=$2::date", [churchId, previousFy(fyStart)])).n);
        throw fail(422, had ? "Last year's lines are already in this year's budget." : "There is no budget for last year to copy.");
      }
      await syncMonthly(t, churchId, fyStart, req.user.id);
      return { ...(await view(t, churchId, fyStart.slice(0, 7))), copiedCount: done.rowCount };
    });
    res.json(out);
  }, { edit: true }));

  // The board's yes: every draft line of the year is approved, and what was approved is kept as the original.
  r.post("/admin/budgets/year/approve", requireStaff, ...gates, wrap(async (req, res) => {
    const churchId = church(req);
    const out = await db.tx(async (t) => {
      const { fyStart } = await yearOf(t, churchId, req.body?.fy);
      const done = await t.result(
        `update church_budget_lines
            set status='APPROVED', approved_by=$3, approved_at=now(), original_months=coalesce(original_months, months), updated_at=now()
          where church_id=$1 and fy_start=$2::date and status='DRAFT'`,
        [churchId, fyStart, req.user.id]
      );
      if (!done.rowCount) throw fail(422, "There is nothing waiting for approval in this year's budget.");
      await syncMonthly(t, churchId, fyStart, req.user.id);
      return { ...(await view(t, churchId, fyStart.slice(0, 7))), approvedCount: done.rowCount };
    });
    res.json(out);
  }, { approve: true }));

  // Which ministry an expense belongs to (empty = the whole church). Kept in the expense's audit log.
  r.put("/admin/expenses/:expenseId/ministry", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    if (!UUID.test(String(req.params.expenseId))) throw fail(404, "That expense was not found.");
    await db.tx(async (t) => {
      const expense = await t.oneOrNone("select id, ministry_id from church_expenses where id=$1 and church_id=$2 for update", [req.params.expenseId, churchId]);
      if (!expense) throw fail(404, "That expense was not found.");
      const wanted = UUID.test(String(req.body?.ministryId || "")) ? await t.oneOrNone("select id, name from church_ministries where id=$1 and church_id=$2", [req.body.ministryId, churchId]) : null;
      if (req.body?.ministryId && !wanted) throw fail(422, "Choose one of the church's ministries.");
      if ((expense.ministry_id || null) === (wanted?.id || null)) return;
      await t.none("update church_expenses set ministry_id=$3, updated_by=$4, updated_at=now() where id=$1 and church_id=$2", [expense.id, churchId, wanted?.id || null, req.user.id]);
      await t.none(
        `insert into church_expense_audit_logs (church_id, expense_id, action, actor_id, before_data, after_data) values ($1,$2,'MINISTRY',$3,$4::jsonb,$5::jsonb)`,
        [churchId, expense.id, req.user.id, JSON.stringify({ ministryId: expense.ministry_id || null }), JSON.stringify({ ministryId: wanted?.id || null, ministryName: wanted?.name || null })]
      );
    });
    res.json({ ok: true });
  }, { edit: true }));

  return r;
}

/**
 * A ministry's approved budget for the financial year today falls in, for its leader (member app, My team):
 * the year's budget, what was budgeted up to this month, what has been spent, what is left, line by line.
 * Returns a Map of ministryId -> budget; a ministry with no approved line is not in it.
 */
export async function readMinistryBudgets(db, churchId, ministryIds) {
  const ids = (ministryIds || []).map(String).filter((x) => UUID.test(x));
  const out = new Map();
  if (!ids.length) return out;
  const startMonth = Number((await db.oneOrNone("select fy_start_month from church_budget_settings where church_id=$1", [churchId]))?.fy_start_month || 1);
  const fyStart = fyStartFor(todayIso(), startMonth);
  const months = monthsOf(fyStart);
  const idx = monthIndex(fyStart, todayIso());
  const [lines, spent] = await Promise.all([
    db.manyOrNone(
      `select ministry_id as "ministryId", category, months::float8[] as months from church_budget_lines
        where church_id=$1 and fy_start=$2::date and kind='EXPENSE' and status='APPROVED' and ministry_id = any($3::uuid[]) order by lower(category)`,
      [churchId, fyStart, ids]
    ),
    db.manyOrNone(
      `select e.ministry_id as "ministryId", lower(trim(coalesce(nullif(trim(e.category), ''), 'Uncategorised'))) as category, to_char(e.expense_date, 'YYYY-MM') as month, coalesce(sum(e.amount),0)::float8 as amount
         from church_expenses e
        where e.church_id=$1 and ${EXPENSE_COUNTS_SQL} and e.ministry_id = any($2::uuid[])
          and e.expense_date >= $3::date and to_char(e.expense_date, 'YYYY-MM') <= $4
        group by 1, 2, 3`,
      [churchId, ids, fyStart, months[11]]
    ),
  ]);
  for (const id of ids) {
    const mine = lines.filter((l) => String(l.ministryId) === id);
    if (!mine.length) continue;
    const rows = mine.map((l) => {
      const actualMonths = months.map((m) => spent.filter((x) => String(x.ministryId) === id && x.category === String(l.category).trim().toLowerCase() && x.month === m).reduce((t, x) => t + Number(x.amount), 0));
      const v = readLine({ kind: "EXPENSE", months: l.months, actualMonths }, idx);
      return { category: l.category, budgetYear: v.budgetYear, budgetToDate: v.budgetToDate, spentToDate: v.actualToDate, left: money(v.budgetYear - v.actualToDate) };
    });
    const total = (k) => money(rows.reduce((t, x) => t + x[k], 0));
    // spending booked to the ministry in a category it has no line for still counts against it
    const spentAll = money(spent.filter((x) => String(x.ministryId) === id && months.slice(0, Math.max(0, idx + 1)).includes(x.month)).reduce((t, x) => t + Number(x.amount), 0));
    out.set(id, { fyStart, from: months[0], to: months[11], budgetYear: total("budgetYear"), budgetToDate: total("budgetToDate"), spentToDate: spentAll, left: money(total("budgetYear") - spentAll), lines: rows });
  }
  return out;
}
