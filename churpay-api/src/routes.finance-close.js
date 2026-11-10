// Closing the books and the accountant's account codes (finance gaps step 1, founder 2026-11-10).
// Finance › Reports › "Close and export" in the portal (public/admin/beta-close.js). The journal file itself comes from
// the accounting workbook (GET /admin/reports/accounting-workbook?format=journal&target=xero|sage|plain).
import express from "express";
import { CHURPAY_ACCOUNTS, JOURNAL_TARGETS } from "./finance-close.js";
import { readFinanceDocument } from "./document-reader.js";
import { churAiUsageFor, recordChurAiUsage } from "./routes.ai.js";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const clean = (v, max = 500) => String(v ?? "").trim().slice(0, max);
const LOCK_ROLES = new Set(["admin", "finance", "accountant", "super"]);
const OPEN_ROLES = new Set(["admin", "super"]);
const isIsoDate = (value) => {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(value || ""))) return false;
  const d = new Date(`${value}T00:00:00.000Z`);
  return Number.isFinite(d.getTime()) && d.toISOString().slice(0, 10) === value;
};
const todayIso = () => new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10); // South African day

export function createFinanceCloseRouter({ db, requireStaff }) {
  const r = express.Router();
  const church = (req) => req.user.church_id || req.user.churchId;
  const role = (req) => String(req.user?.role || "").toLowerCase();
  const wrap = (fn) => async (req, res) => {
    try {
      if (!church(req)) throw fail(400, "Sign in to a church first.");
      if (!LOCK_ROLES.has(role(req)) && !(req.method === "GET" && role(req) === "pastor")) throw fail(403, "Only the church admin or finance team can close the books.");
      await fn(req, res);
    } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[finance-close]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete that. Please try again." : e.message, code: e.code || undefined });
    }
  };

  const state = async (req) => {
    const churchId = church(req);
    const [lock, events, codes] = await Promise.all([
      db.oneOrNone(
        `select l.locked_until::text as "lockedUntil", l.note, l.locked_at as "lockedAt", m.full_name as "lockedByName"
           from church_finance_period_locks l left join members m on m.id = l.locked_by where l.church_id=$1`,
        [churchId]
      ),
      db.manyOrNone(
        `select e.action, e.locked_until::text as "lockedUntil", e.previous_until::text as "previousUntil", e.reason, e.created_at as "createdAt", m.full_name as "actorName"
           from church_finance_period_lock_events e left join members m on m.id = e.actor_id
          where e.church_id=$1 order by e.created_at desc limit 12`,
        [churchId]
      ),
      db.manyOrNone(`select churpay_code as code, their_code as "theirCode", their_name as "theirName" from church_finance_account_codes where church_id=$1`, [churchId]),
    ]);
    const mine = Object.fromEntries(codes.map((c) => [c.code, c]));
    return {
      lockedUntil: lock?.lockedUntil || null,
      note: lock?.note || "",
      lockedAt: lock?.lockedAt || null,
      lockedByName: lock?.lockedByName || "",
      events,
      accounts: CHURPAY_ACCOUNTS.map((a) => ({ ...a, theirCode: mine[a.code]?.theirCode || "", theirName: mine[a.code]?.theirName || "" })),
      targets: Object.entries(JOURNAL_TARGETS).map(([id, label]) => ({ id, label })),
      canLock: LOCK_ROLES.has(role(req)),
      canOpen: OPEN_ROLES.has(role(req)),
      today: todayIso(),
    };
  };

  r.get("/admin/finance/close", requireStaff, wrap(async (req, res) => res.json(await state(req))));

  // Close the books up to a day (the end of a month or year). Moving the date later is a close; earlier is an "open".
  r.put("/admin/finance/close", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const until = req.body?.lockedUntil === null || req.body?.lockedUntil === "" ? null : clean(req.body?.lockedUntil, 10);
    const reason = clean(req.body?.reason, 500);
    const note = clean(req.body?.note, 500);
    if (until !== null && !isIsoDate(until)) throw fail(422, "Choose the last day to close.");
    if (until && until > todayIso()) throw fail(422, "The books can only be closed up to today.");
    await db.tx(async (t) => {
      const current = await t.oneOrNone("select locked_until::text as until from church_finance_period_locks where church_id=$1 for update", [churchId]);
      const previous = current?.until || null;
      if (previous === until) return;
      const opening = until === null || (previous && until < previous);
      if (opening) {
        if (!OPEN_ROLES.has(role(req))) throw fail(403, "Only the church admin can open closed books again.");
        if (reason.length < 5) throw fail(422, "Say why the books are being opened again. The auditor sees it.");
      }
      if (until === null) await t.none("delete from church_finance_period_locks where church_id=$1", [churchId]);
      else {
        await t.none(
          `insert into church_finance_period_locks (church_id, locked_until, note, locked_by, locked_at) values ($1,$2,$3,$4,now())
           on conflict (church_id) do update set locked_until=excluded.locked_until, note=excluded.note, locked_by=excluded.locked_by, locked_at=now()`,
          [churchId, until, note || null, req.user.id]
        );
      }
      await t.none(
        `insert into church_finance_period_lock_events (church_id, action, locked_until, previous_until, reason, actor_id) values ($1,$2,$3,$4,$5,$6)`,
        [churchId, opening ? "OPEN" : "LOCK", until, previous, opening ? reason : note || null, req.user.id]
      );
    });
    res.json(await state(req));
  }));

  // The accountant's own codes for each Churpay account, used in the journal export.
  r.put("/admin/finance/account-codes", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const list = Array.isArray(req.body?.accounts) ? req.body.accounts : [];
    const known = new Set(CHURPAY_ACCOUNTS.map((a) => a.code));
    await db.tx(async (t) => {
      for (const item of list) {
        const code = clean(item?.code, 10);
        if (!known.has(code)) continue;
        const theirCode = clean(item?.theirCode, 40);
        const theirName = clean(item?.theirName, 120);
        if (!theirCode) await t.none("delete from church_finance_account_codes where church_id=$1 and churpay_code=$2", [churchId, code]);
        else {
          await t.none(
            `insert into church_finance_account_codes (church_id, churpay_code, their_code, their_name, updated_by, updated_at) values ($1,$2,$3,$4,$5,now())
             on conflict (church_id, churpay_code) do update set their_code=excluded.their_code, their_name=excluded.their_name, updated_by=excluded.updated_by, updated_at=now()`,
            [churchId, code, theirCode, theirName || null, req.user.id]
          );
        }
      }
    });
    res.json(await state(req));
  }));

  // ---- Step 2: money moved between funds, and the fund an expense was paid from ----
  const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  const readMoney = (v) => {
    // typed money: a comma is the cents separator (feedback_sa_money_comma)
    const t = String(v ?? "").trim().replace(/\s+/g, "").replace(/^R/i, "");
    const n = Number(t.includes(",") && !t.includes(".") ? t.replace(",", ".") : t.replace(/,/g, ""));
    return Number.isFinite(n) ? Math.round(n * 100) / 100 : NaN;
  };
  const fundOf = async (t, churchId, id) => {
    if (!UUID.test(String(id || ""))) return null;
    return t.oneOrNone("select id, name, coalesce(restricted,false) as restricted, purpose from funds where id=$1 and church_id=$2", [id, churchId]);
  };

  r.get("/admin/finance/fund-transfers", requireStaff, wrap(async (req, res) => {
    const rows = await db.manyOrNone(
      `select x.id, x.amount::numeric as amount, x.transfer_date::text as "transferDate", x.reason, x.status, x.void_reason as "voidReason",
              x.from_fund_id as "fromFundId", ff.name as "fromFundName", coalesce(ff.restricted,false) as "fromRestricted",
              x.to_fund_id as "toFundId", tf.name as "toFundName", m.full_name as "createdByName", x.created_at as "createdAt"
         from church_fund_transfers x
         join funds ff on ff.id = x.from_fund_id join funds tf on tf.id = x.to_fund_id
         left join members m on m.id = x.created_by
        where x.church_id=$1 order by x.transfer_date desc, x.created_at desc limit 200`,
      [church(req)]
    );
    res.json({ transfers: rows.map((row) => ({ ...row, amount: Number(row.amount) })) });
  }));

  r.post("/admin/finance/fund-transfers", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const amount = readMoney(req.body?.amount);
    const reason = clean(req.body?.reason, 500);
    const date = clean(req.body?.transferDate, 10) || todayIso();
    if (!(amount > 0)) throw fail(422, "Type the amount to move.");
    if (!isIsoDate(date) || date > todayIso()) throw fail(422, "Choose the day of the move, today or earlier.");
    if (reason.length < 3) throw fail(422, "Say why the money moves. It shows in the reports.");
    const row = await db.tx(async (t) => {
      const from = await fundOf(t, churchId, req.body?.fromFundId);
      const to = await fundOf(t, churchId, req.body?.toFundId);
      if (!from || !to) throw fail(422, "Choose the fund the money comes from and the fund it goes to.");
      if (from.id === to.id) throw fail(422, "Choose two different funds.");
      // restricted money leaves its fund only when the admin releases it, with the reason on record
      if (from.restricted && !OPEN_ROLES.has(role(req))) throw fail(403, `${from.name} is restricted. Only the church admin can move money out of it.`);
      if (from.restricted && reason.length < 10) throw fail(422, `${from.name} is restricted. Say how this move keeps to its purpose, or who agreed to release it.`);
      return t.one(
        `insert into church_fund_transfers (church_id, from_fund_id, to_fund_id, amount, transfer_date, reason, created_by)
         values ($1,$2,$3,$4,$5,$6,$7) returning id`,
        [churchId, from.id, to.id, amount, date, reason, req.user.id]
      );
    });
    res.status(201).json({ ok: true, id: row.id });
  }));

  r.post("/admin/finance/fund-transfers/:id/void", requireStaff, wrap(async (req, res) => {
    const reason = clean(req.body?.reason, 500);
    if (!UUID.test(String(req.params.id))) throw fail(404, "That move was not found.");
    if (reason.length < 3) throw fail(422, "Say why the move is cancelled.");
    const row = await db.oneOrNone(
      `update church_fund_transfers set status='VOIDED', voided_by=$3, voided_at=now(), void_reason=$4
        where id=$1 and church_id=$2 and status='ACTIVE' returning id`,
      [req.params.id, church(req), req.user.id, reason]
    );
    if (!row) throw fail(404, "That move was not found, or is already cancelled.");
    res.json({ ok: true });
  }));

  // ---- Step 5: read a receipt or a supplier's invoice into the form (one CHUR AI use per read) ----
  r.post("/admin/finance/read-document", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const kind = String(req.body?.kind || "RECEIPT").toUpperCase() === "INVOICE" ? "INVOICE" : "RECEIPT";
    const allowance = await churAiUsageFor(churchId).catch(() => null);
    if (allowance?.capped) {
      throw fail(429, `Your church has used all ${allowance.limit} CHUR AI uses for this month, so this cannot be read. Type the numbers in; reading starts again on the 1st.`, "CHUR_AI_MONTHLY_LIMIT");
    }
    const { fields, model, usage } = await readFinanceDocument(req.body?.file, { kind, identity: `church-${String(churchId).slice(0, 8)}` });
    await recordChurAiUsage({ churchId, actor: req.user?.email || req.user?.id, surface: kind === "INVOICE" ? "invoice_reader" : "receipt_reader", model, usage });
    if (!fields.isFinanceDocument) throw fail(422, "That does not look like a receipt or an invoice. Type the numbers in.");
    res.json({ ok: true, kind, fields, allowance: allowance?.limit != null ? { limit: allowance.limit, remaining: Math.max(0, allowance.remaining - 1) } : null });
  }));

  // Which fund paid an expense (empty = not from one fund). Kept in the expense's audit log.
  r.put("/admin/expenses/:expenseId/fund", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    if (!UUID.test(String(req.params.expenseId))) throw fail(404, "That expense was not found.");
    await db.tx(async (t) => {
      const expense = await t.oneOrNone("select id, fund_id from church_expenses where id=$1 and church_id=$2 for update", [req.params.expenseId, churchId]);
      if (!expense) throw fail(404, "That expense was not found.");
      const wanted = req.body?.fundId ? await fundOf(t, churchId, req.body.fundId) : null;
      if (req.body?.fundId && !wanted) throw fail(422, "Choose one of the church's funds.");
      if ((expense.fund_id || null) === (wanted?.id || null)) return;
      await t.none("update church_expenses set fund_id=$3, updated_by=$4, updated_at=now() where id=$1 and church_id=$2", [expense.id, churchId, wanted?.id || null, req.user.id]);
      await t.none(
        `insert into church_expense_audit_logs (church_id, expense_id, action, actor_id, before_data, after_data) values ($1,$2,'FUND',$3,$4::jsonb,$5::jsonb)`,
        [churchId, expense.id, req.user.id, JSON.stringify({ fundId: expense.fund_id || null }), JSON.stringify({ fundId: wanted?.id || null, fundName: wanted?.name || null })]
      );
    });
    res.json({ ok: true });
  }));

  return r;
}
