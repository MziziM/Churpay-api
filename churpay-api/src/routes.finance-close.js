// Closing the books and the accountant's account codes (finance gaps step 1, founder 2026-11-10).
// Finance › Reports › "Close and export" in the portal (public/admin/beta-close.js). The journal file itself comes from
// the accounting workbook (GET /admin/reports/accounting-workbook?format=journal&target=xero|sage|plain).
import express from "express";
import { CHURPAY_ACCOUNTS, JOURNAL_TARGETS } from "./finance-close.js";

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

  return r;
}
