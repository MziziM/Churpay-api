// Recurring expenses (remaining gaps batch B, founder 2026-11-10): rent, insurance, the copier lease, set up once. Each
// morning (the 07:15 Purchase loop) a template whose day has come creates a PENDING expense that goes through approval
// like any other; nothing is approved or paid by itself. A day in closed books is skipped and noted on the template.
import { nextRecurringDate } from "./purchase-rules.js";

const MAX_PER_RUN = 3; // a template that fell behind catches up three periods a morning at most

export async function runRecurringExpenses({ db = null, today = new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10) } = {}) {
  db = db || (await import("./db.js")).db;
  const due = await db.any(
    `select *, next_date::text as next_iso, ends_on::text as ends_iso from church_recurring_expenses where active and next_date <= $1::date and (ends_on is null or next_date <= ends_on) order by next_date limit 500`,
    [today]
  );
  const out = { templates: due.length, created: 0, skipped: 0, ended: 0 };
  for (const tpl of due) {
    // dates as text: a JS Date of a date column shifts a day with the server's time zone
    let next = tpl.next_iso;
    const endsOn = tpl.ends_iso || null;
    let lastCreated = null, lastError = null;
    for (let i = 0; i < MAX_PER_RUN && next <= today && (!endsOn || next <= endsOn); i += 1) {
      try {
        await db.tx(async (t) => {
          const e = await t.one(
            `insert into church_expenses (church_id, amount, vat_amount, category, payee, description, reference, source, expense_date, status, created_by, updated_by, campus_id, fund_id, recurring_id)
             values ($1,$2,$3,$4,$5,$6,null,'RECURRING',$7,'PENDING',$8,$8,$9,$10,$11) returning id`,
            [tpl.church_id, tpl.amount, tpl.vat_amount || 0, tpl.category, tpl.payee, tpl.description || `${tpl.payee} · ${tpl.frequency.toLowerCase()}`, next, tpl.created_by, tpl.campus_id, tpl.fund_id, tpl.id]
          );
          await t.none(
            "insert into church_expense_audit_logs (church_id, expense_id, action, actor_id, after_data, reason) values ($1,$2,'CREATE',$3,$4::jsonb,$5)",
            [tpl.church_id, e.id, tpl.created_by, JSON.stringify({ amount: Number(tpl.amount), payee: tpl.payee, recurring: tpl.id, date: next }), "Created by a recurring expense"]
          );
        });
        lastCreated = next; out.created += 1;
      } catch (err) {
        lastError = err?.code === "CPL01" ? `Skipped ${next}: the books are closed for that day.` : `Could not create ${next}: ${String(err?.message || err).slice(0, 160)}`;
        out.skipped += 1;
        if (err?.code !== "CPL01") console.error("[recurring-expenses]", tpl.id, err?.message || err);
      }
      next = nextRecurringDate(next, tpl.frequency, tpl.day_of_month);
    }
    const finished = endsOn && next > endsOn;
    if (finished) out.ended += 1;
    await db.none(
      `update church_recurring_expenses set next_date=$2, last_created_on=coalesce($3::date, last_created_on), last_error=$4, active = active and not $5, updated_at=now() where id=$1`,
      [tpl.id, next, lastCreated, lastError, !!finished]
    );
  }
  return out;
}
