// Closing the books and the accountant's account codes (finance gaps step 1, founder 2026-11-10).
// Finance › Reports › "Close and export" in the portal (public/admin/beta-close.js). The journal file itself comes from
// the accounting workbook (GET /admin/reports/accounting-workbook?format=journal&target=xero|sage|plain).
import express from "express";
import { CHURPAY_ACCOUNTS, JOURNAL_TARGETS } from "./finance-close.js";
import { readFinanceDocument } from "./document-reader.js";
import { ensureChart, checkJournal, ACCOUNT_TYPE_LABEL, JOURNAL_BLOCKED_CHURPAY_CODES } from "./general-ledger.js";
import { firstRecurringDate, owedBucket, OWED_BUCKETS } from "./purchase-rules.js";
import { invoiceTotals, invoiceOutstanding, salesInvoiceNumber, vatPeriodFor, vatSummary } from "./sales-invoices.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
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

  // ---- Step 6a: the church's own chart of accounts, categories posted to accounts, manual journals ----
  const TYPES = ["ASSET", "LIABILITY", "EQUITY", "INCOME", "EXPENSE"];
  const ledgerState = async (req) => {
    const churchId = church(req);
    await ensureChart(db, churchId);
    const [accounts, categoryAccounts, journals, lines, expenseCats, incomeCats, funds] = await Promise.all([
      db.manyOrNone(
        `select a.id, a.code, a.name, a.type, a.churpay_code as "churpayCode", a.active,
                exists (select 1 from church_gl_journal_lines l where l.account_id = a.id) as used
           from church_gl_accounts a where a.church_id=$1 order by a.code`,
        [churchId]
      ),
      db.manyOrNone(`select kind, category, account_id as "accountId" from church_gl_category_accounts where church_id=$1 order by kind, lower(category)`, [churchId]),
      db.manyOrNone(
        `select j.id, j.ref, j.journal_date::text as "journalDate", j.kind, j.description, j.reverses_id as "reversesId", m.full_name as "createdByName", j.created_at as "createdAt",
                (select r.ref from church_gl_journals r where r.reverses_id = j.id limit 1) as "reversedBy"
           from church_gl_journals j left join members m on m.id = j.created_by
          where j.church_id=$1 order by j.journal_date desc, j.created_at desc limit 100`,
        [churchId]
      ),
      db.manyOrNone(
        `select l.journal_id as "journalId", l.account_id as "accountId", a.code, a.name, l.debit::float as debit, l.credit::float as credit, l.memo, f.name as "fundName"
           from church_gl_journal_lines l join church_gl_accounts a on a.id = l.account_id left join funds f on f.id = l.fund_id
          where l.church_id=$1 and l.journal_id in (select id from church_gl_journals where church_id=$1 order by journal_date desc, created_at desc limit 100)`,
        [churchId]
      ),
      db.manyOrNone(`select distinct coalesce(nullif(trim(category),''),'Uncategorised') as c from church_expenses where church_id=$1 order by 1`, [churchId]),
      db.manyOrNone(`select distinct coalesce(nullif(trim(category),''),'General') as c from church_income where church_id=$1 order by 1`, [churchId]),
      db.manyOrNone(`select id, name from funds where church_id=$1 and coalesce(active,true) order by name`, [churchId]),
    ]);
    const byJournal = lines.reduce((m, l) => ((m[l.journalId] = m[l.journalId] || []).push(l), m), {});
    return {
      accounts: accounts.map((a) => ({ ...a, typeLabel: ACCOUNT_TYPE_LABEL[a.type], journalAllowed: !JOURNAL_BLOCKED_CHURPAY_CODES.includes(String(a.churpayCode || "")) })),
      categoryAccounts,
      categories: { EXPENSE: expenseCats.map((x) => x.c), INCOME: incomeCats.map((x) => x.c) },
      journals: journals.map((j) => ({ ...j, lines: byJournal[j.id] || [] })),
      funds,
      canEdit: LOCK_ROLES.has(role(req)),
      today: todayIso(),
    };
  };
  r.get("/admin/finance/ledger", requireStaff, wrap(async (req, res) => res.json(await ledgerState(req))));

  const accountFields = (b) => ({ code: clean(b?.code, 20), name: clean(b?.name, 120), type: String(b?.type || "").toUpperCase(), active: b?.active !== false && b?.active !== "false" });
  r.post("/admin/finance/ledger/accounts", requireStaff, wrap(async (req, res) => {
    const f = accountFields(req.body);
    if (!/^[A-Za-z0-9.\-/]{1,20}$/.test(f.code)) throw fail(422, "Give the account a code: letters, numbers, dots or dashes.");
    if (!f.name) throw fail(422, "Give the account a name.");
    if (!TYPES.includes(f.type)) throw fail(422, "Choose what kind of account it is.");
    const taken = await db.oneOrNone("select 1 from church_gl_accounts where church_id=$1 and lower(code)=lower($2)", [church(req), f.code]);
    if (taken) throw fail(409, `Code ${f.code} is already used.`);
    await db.none("insert into church_gl_accounts (church_id, code, name, type) values ($1,$2,$3,$4)", [church(req), f.code, f.name, f.type]);
    res.status(201).json(await ledgerState(req));
  }));
  r.patch("/admin/finance/ledger/accounts/:id", requireStaff, wrap(async (req, res) => {
    if (!UUID.test(String(req.params.id))) throw fail(404, "Account not found.");
    const a = await db.oneOrNone("select * from church_gl_accounts where id=$1 and church_id=$2", [req.params.id, church(req)]);
    if (!a) throw fail(404, "Account not found.");
    const f = accountFields({ ...a, ...req.body });
    if (!/^[A-Za-z0-9.\-/]{1,20}$/.test(f.code)) throw fail(422, "Give the account a code: letters, numbers, dots or dashes.");
    if (!f.name) throw fail(422, "Give the account a name.");
    // the workbook's own accounts keep their kind, and stay on (gifts and expenses post to them)
    const type = a.churpay_code ? a.type : TYPES.includes(f.type) ? f.type : a.type;
    const active = a.churpay_code ? true : f.active;
    const taken = await db.oneOrNone("select 1 from church_gl_accounts where church_id=$1 and lower(code)=lower($2) and id<>$3", [church(req), f.code, a.id]);
    if (taken) throw fail(409, `Code ${f.code} is already used.`);
    await db.none("update church_gl_accounts set code=$3, name=$4, type=$5, active=$6, updated_at=now() where id=$1 and church_id=$2", [a.id, church(req), f.code, f.name, type, active]);
    res.json(await ledgerState(req));
  }));
  // which account an expense or other-income category posts to (empty = the church's main expense or income account)
  r.put("/admin/finance/ledger/categories", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const list = Array.isArray(req.body?.categories) ? req.body.categories.slice(0, 300) : [];
    await db.tx(async (t) => {
      for (const item of list) {
        const kind = String(item?.kind || "").toUpperCase() === "INCOME" ? "INCOME" : "EXPENSE";
        const category = clean(item?.category, 120);
        if (!category) continue;
        if (!item?.accountId) { await t.none("delete from church_gl_category_accounts where church_id=$1 and kind=$2 and lower(category)=lower($3)", [churchId, kind, category]); continue; }
        const acct = UUID.test(String(item.accountId)) ? await t.oneOrNone("select id, type from church_gl_accounts where id=$1 and church_id=$2", [item.accountId, churchId]) : null;
        if (!acct) throw fail(422, `Choose one of the church's accounts for ${category}.`);
        if (kind === "EXPENSE" && !["EXPENSE", "ASSET"].includes(acct.type)) throw fail(422, `${category} is an expense: choose an expense account (or an asset account for equipment).`);
        if (kind === "INCOME" && acct.type !== "INCOME") throw fail(422, `${category} is income: choose an income account.`);
        await t.none(
          `insert into church_gl_category_accounts (church_id, kind, category, account_id) values ($1,$2,$3,$4)
           on conflict (church_id, kind, lower(category)) do update set account_id=excluded.account_id, updated_at=now()`,
          [churchId, kind, category, acct.id]
        );
      }
    });
    res.json(await ledgerState(req));
  }));
  const nextJournalRef = async (t, churchId, day) => {
    await t.none("select pg_advisory_xact_lock(hashtext($1))", [`gl-journal-${churchId}`]);
    const year = String(day).slice(0, 4);
    const row = await t.one("select count(*)::int as n from church_gl_journals where church_id=$1 and ref like $2", [churchId, `JNL-${year}-%`]);
    return `JNL-${year}-${String(row.n + 1).padStart(4, "0")}`;
  };
  r.post("/admin/finance/ledger/journals", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const day = clean(req.body?.journalDate, 10) || todayIso();
    const description = clean(req.body?.description, 500);
    const kind = String(req.body?.kind || "MANUAL").toUpperCase() === "OPENING" ? "OPENING" : "MANUAL";
    if (!isIsoDate(day) || day > todayIso()) throw fail(422, "Choose the journal's day, today or earlier.");
    if (description.length < 3) throw fail(422, "Say what the journal is for. The auditor reads it.");
    const lines = (Array.isArray(req.body?.lines) ? req.body.lines : []).map((l) => ({ accountId: String(l?.accountId || ""), debit: readMoney(l?.debit || 0), credit: readMoney(l?.credit || 0), fundId: UUID.test(String(l?.fundId || "")) ? l.fundId : null, memo: clean(l?.memo, 200) || null }))
      .filter((l) => l.accountId || l.debit || l.credit);
    const out = await db.tx(async (t) => {
      const accounts = await t.manyOrNone("select id, code, name, type, churpay_code, active from church_gl_accounts where church_id=$1", [churchId]);
      const check = checkJournal(lines, Object.fromEntries(accounts.map((a) => [a.id, a])));
      if (!check.ok) throw fail(422, check.error);
      for (const l of lines) if (l.fundId && !(await t.oneOrNone("select 1 from funds where id=$1 and church_id=$2", [l.fundId, churchId]))) throw fail(422, "Choose one of the church's funds.");
      const ref = await nextJournalRef(t, churchId, day);
      const j = await t.one("insert into church_gl_journals (church_id, ref, journal_date, kind, description, created_by) values ($1,$2,$3,$4,$5,$6) returning id", [churchId, ref, day, kind, description, req.user.id]);
      for (const l of lines) {
        await t.none("insert into church_gl_journal_lines (church_id, journal_id, account_id, debit, credit, fund_id, memo) values ($1,$2,$3,$4,$5,$6,$7)", [churchId, j.id, l.accountId, l.debit || 0, l.credit || 0, l.fundId, l.memo]);
      }
      return { id: j.id, ref, total: check.debit };
    });
    res.status(201).json({ ok: true, ...out });
  }));
  // a journal is never edited: a reversing journal (dated today, or a chosen day) takes it out
  r.post("/admin/finance/ledger/journals/:id/reverse", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    if (!UUID.test(String(req.params.id))) throw fail(404, "Journal not found.");
    const reason = clean(req.body?.reason, 500);
    const day = clean(req.body?.journalDate, 10) || todayIso();
    if (reason.length < 3) throw fail(422, "Say why it is reversed.");
    if (!isIsoDate(day) || day > todayIso()) throw fail(422, "Choose the reversal's day, today or earlier.");
    const out = await db.tx(async (t) => {
      const j = await t.oneOrNone("select * from church_gl_journals where id=$1 and church_id=$2", [req.params.id, churchId]);
      if (!j) throw fail(404, "Journal not found.");
      if (j.kind === "REVERSAL") throw fail(409, "This journal is itself a reversal.");
      const done = await t.oneOrNone("select ref from church_gl_journals where reverses_id=$1", [j.id]);
      if (done) throw fail(409, `Already reversed by ${done.ref}.`);
      const lines = await t.manyOrNone("select account_id, debit, credit, fund_id, memo from church_gl_journal_lines where journal_id=$1", [j.id]);
      const ref = await nextJournalRef(t, churchId, day);
      const r2 = await t.one(
        "insert into church_gl_journals (church_id, ref, journal_date, kind, description, reverses_id, created_by) values ($1,$2,$3,'REVERSAL',$4,$5,$6) returning id",
        [churchId, ref, day, `Reverses ${j.ref}: ${reason}`, j.id, req.user.id]
      );
      for (const l of lines) {
        await t.none("insert into church_gl_journal_lines (church_id, journal_id, account_id, debit, credit, fund_id, memo) values ($1,$2,$3,$4,$5,$6,$7)", [churchId, r2.id, l.account_id, l.credit, l.debit, l.fund_id, l.memo]);
      }
      return { id: r2.id, ref };
    });
    res.status(201).json({ ok: true, ...out });
  }));

  // ---- Remaining gaps batch B: recurring expenses (each one created as PENDING for approval by the morning job) ----
  const FREQ = ["MONTHLY", "QUARTERLY", "YEARLY"];
  const recurringList = async (req) => db.manyOrNone(
    `select r.id, r.payee, r.category, r.amount::float as amount, r.vat_amount::float as "vatAmount", r.description, r.fund_id as "fundId", f.name as "fundName",
            r.campus_id as "campusId", r.frequency, r.day_of_month as "dayOfMonth", r.next_date::text as "nextDate", r.ends_on::text as "endsOn", r.active,
            r.last_created_on::text as "lastCreatedOn", r.last_error as "lastError", m.full_name as "createdByName"
       from church_recurring_expenses r left join funds f on f.id = r.fund_id left join members m on m.id = r.created_by
      where r.church_id=$1 order by r.active desc, r.next_date`,
    [church(req)]
  );
  r.get("/admin/finance/recurring-expenses", requireStaff, wrap(async (req, res) => res.json({ recurring: await recurringList(req), today: todayIso() })));
  r.post("/admin/finance/recurring-expenses", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const b = req.body || {};
    const payee = clean(b.payee, 180), category = clean(b.category, 120), description = clean(b.description, 500) || null;
    const amount = readMoney(b.amount), vat = b.vatAmount === "" || b.vatAmount == null ? 0 : readMoney(b.vatAmount);
    const frequency = FREQ.includes(String(b.frequency || "").toUpperCase()) ? String(b.frequency).toUpperCase() : "MONTHLY";
    const dayOfMonth = Math.min(28, Math.max(1, Math.round(Number(b.dayOfMonth) || 1)));
    const startsOn = isIsoDate(clean(b.startsOn, 10)) ? clean(b.startsOn, 10) : todayIso();
    const endsOn = isIsoDate(clean(b.endsOn, 10)) ? clean(b.endsOn, 10) : null;
    if (!payee) throw fail(422, "Say who is paid, for example the landlord.");
    if (!category) throw fail(422, "Choose the expense category.");
    if (!(amount > 0)) throw fail(422, "Give the amount, in rand.");
    if (!(vat >= 0) || vat >= amount) throw fail(422, "The VAT must be less than the amount.");
    const nextDate = firstRecurringDate(startsOn, dayOfMonth);
    if (endsOn && endsOn < nextDate) throw fail(422, "The last day must be after the first time it is due.");
    const fundId = UUID.test(String(b.fundId || "")) && (await db.oneOrNone("select 1 from funds where id=$1 and church_id=$2", [b.fundId, churchId])) ? b.fundId : null;
    await db.none(
      `insert into church_recurring_expenses (church_id, payee, category, amount, vat_amount, description, fund_id, frequency, day_of_month, next_date, ends_on, created_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
      [churchId, payee, category, amount, vat || 0, description, fundId, frequency, dayOfMonth, nextDate, endsOn, req.user.id]
    );
    res.status(201).json({ ok: true, nextDate, recurring: await recurringList(req) });
  }));
  r.patch("/admin/finance/recurring-expenses/:id", requireStaff, wrap(async (req, res) => {
    if (!UUID.test(String(req.params.id))) throw fail(404, "That recurring expense was not found.");
    const b = req.body || {};
    const cur = await db.oneOrNone("select * from church_recurring_expenses where id=$1 and church_id=$2", [req.params.id, church(req)]);
    if (!cur) throw fail(404, "That recurring expense was not found.");
    const amount = b.amount === undefined ? Number(cur.amount) : readMoney(b.amount);
    if (!(amount > 0)) throw fail(422, "Give the amount, in rand.");
    const active = b.active === undefined ? cur.active : b.active === true || b.active === "true";
    const endsOn = b.endsOn === undefined ? cur.ends_on : isIsoDate(clean(b.endsOn, 10)) ? clean(b.endsOn, 10) : null;
    await db.none("update church_recurring_expenses set amount=$3, active=$4, ends_on=$5, updated_at=now() where id=$1 and church_id=$2", [cur.id, church(req), amount, active, endsOn]);
    res.json({ ok: true, recurring: await recurringList(req) });
  }));

  // ---- Remaining gaps batch C: invoices the church sends, and what is owed to it ----
  const randCents = (n) => { const [w, c] = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split("."); return "R" + Number(w).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, " ") + "," + c; };
  const htmlEsc = (v) => String(v ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
  const vatSettings = async (churchId) => {
    const row = await db.oneOrNone("select registered, vat_number, period_months, first_period_month from church_vat_settings where church_id=$1", [churchId]);
    return { registered: !!row?.registered, vatNumber: row?.vat_number || "", periodMonths: Number(row?.period_months || 2), firstPeriodMonth: Number(row?.first_period_month || 1) };
  };
  const invoicesState = async (req) => {
    const churchId = church(req);
    const today = todayIso();
    const [customers, invoices, lines, payments, vat, incomeCats, funds] = await Promise.all([
      db.manyOrNone(`select id, name, email, phone, address, vat_number as "vatNumber" from church_customers where church_id=$1 and active order by lower(name)`, [churchId]),
      db.manyOrNone(
        `select i.id, i.number, i.customer_id as "customerId", c.name as "customerName", c.email as "customerEmail", i.issue_date::text as "issueDate", i.due_date::text as "dueDate",
                i.category, i.fund_id as "fundId", i.notes, i.subtotal::float as subtotal, i.vat::float as vat, i.total::float as total, i.status, i.void_reason as "voidReason",
                i.sent_to as "sentTo", i.sent_at as "sentAt", coalesce((select sum(p.amount) from church_sales_invoice_payments p where p.invoice_id = i.id),0)::float as paid,
                ($2::date - i.due_date)::int as "daysLate"
           from church_sales_invoices i join church_customers c on c.id = i.customer_id
          where i.church_id=$1 order by i.issue_date desc, i.number desc limit 300`,
        [churchId, today]
      ),
      db.manyOrNone(`select invoice_id as "invoiceId", description, quantity::float as quantity, unit_price::float as "unitPrice", vat_rate::float as "vatRate", line_total::float as "lineTotal", line_vat::float as "lineVat" from church_sales_invoice_lines where church_id=$1`, [churchId]),
      db.manyOrNone(`select invoice_id as "invoiceId", paid_on::text as "paidOn", amount::float as amount, reference from church_sales_invoice_payments where church_id=$1 order by paid_on`, [churchId]),
      vatSettings(churchId),
      db.manyOrNone(`select distinct coalesce(nullif(trim(category),''),'General') as c from church_income where church_id=$1 and source <> 'PURCHASE_CREDIT' order by 1`, [churchId]),
      db.manyOrNone(`select id, name from funds where church_id=$1 and coalesce(active,true) order by name`, [churchId]),
    ]);
    const by = (rows) => rows.reduce((m, r) => ((m[r.invoiceId] = m[r.invoiceId] || []).push(r), m), {});
    const lBy = by(lines), pBy = by(payments);
    const list = invoices.map((i) => {
      const outstanding = i.status === "VOIDED" ? 0 : invoiceOutstanding(i.total, i.paid);
      return { ...i, lines: lBy[i.id] || [], payments: pBy[i.id] || [], outstanding, state: i.status === "VOIDED" ? "VOIDED" : outstanding <= 0 ? "PAID" : i.paid > 0 ? "PART_PAID" : "OPEN", bucket: outstanding > 0 ? owedBucket(i.daysLate) : null };
    });
    const open = list.filter((i) => i.outstanding > 0);
    const buckets = OWED_BUCKETS.map((b) => { const inB = open.filter((i) => i.bucket === b.key); return { ...b, count: inB.length, total: Math.round(inB.reduce((s2, i) => s2 + i.outstanding, 0) * 100) / 100 }; });
    return { customers, invoices: list, buckets, owedToChurch: Math.round(open.reduce((s2, i) => s2 + i.outstanding, 0) * 100) / 100, vat, incomeCategories: incomeCats.map((x) => x.c), funds, today, canEdit: LOCK_ROLES.has(role(req)) };
  };
  r.get("/admin/finance/invoices", requireStaff, wrap(async (req, res) => res.json(await invoicesState(req))));
  r.post("/admin/finance/customers", requireStaff, wrap(async (req, res) => {
    const b = req.body || {};
    const name = clean(b.name, 160), email = clean(b.email, 160).toLowerCase();
    if (!name) throw fail(422, "Give the customer's name.");
    if (email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) throw fail(422, "That email address does not look right.");
    const row = await db.one(
      "insert into church_customers (church_id, name, email, phone, address, vat_number) values ($1,$2,$3,$4,$5,$6) returning id",
      [church(req), name, email || null, clean(b.phone, 40) || null, clean(b.address, 300) || null, clean(b.vatNumber, 30) || null]
    );
    res.status(201).json({ ok: true, id: row.id });
  }));
  r.post("/admin/finance/invoices", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const b = req.body || {};
    const customer = UUID.test(String(b.customerId || "")) ? await db.oneOrNone("select id from church_customers where id=$1 and church_id=$2", [b.customerId, churchId]) : null;
    if (!customer) throw fail(422, "Choose who the invoice is for.");
    const issueDate = isIsoDate(clean(b.issueDate, 10)) ? clean(b.issueDate, 10) : todayIso();
    const dueDate = isIsoDate(clean(b.dueDate, 10)) ? clean(b.dueDate, 10) : issueDate;
    if (dueDate < issueDate) throw fail(422, "The due date cannot be before the invoice date.");
    const category = clean(b.category, 120);
    if (!category) throw fail(422, "Choose what kind of income it is, for example Hall hire.");
    const vat = await vatSettings(churchId);
    const totals = invoiceTotals(b.lines, { vatRegistered: vat.registered });
    if (!totals.ok) throw fail(422, totals.error);
    const fundId = UUID.test(String(b.fundId || "")) && (await db.oneOrNone("select 1 from funds where id=$1 and church_id=$2", [b.fundId, churchId])) ? b.fundId : null;
    const out = await db.tx(async (t) => {
      await t.none("select pg_advisory_xact_lock(hashtext($1))", [`sales-invoice-${churchId}`]);
      const year = issueDate.slice(0, 4);
      const n = await t.one("select count(*)::int as n from church_sales_invoices where church_id=$1 and number like $2", [churchId, `INV-${year}-%`]);
      const number = salesInvoiceNumber(year, n.n + 1);
      const inv = await t.one(
        `insert into church_sales_invoices (church_id, number, customer_id, issue_date, due_date, category, fund_id, notes, subtotal, vat, total, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) returning id`,
        [churchId, number, customer.id, issueDate, dueDate, category, fundId, clean(b.notes, 1000) || null, totals.subtotal, totals.vat, totals.total, req.user.id]
      );
      for (const l of totals.lines) {
        await t.none(
          "insert into church_sales_invoice_lines (church_id, invoice_id, description, quantity, unit_price, vat_rate, line_total, line_vat) values ($1,$2,$3,$4,$5,$6,$7,$8)",
          [churchId, inv.id, l.description, l.quantity, l.unitPrice, l.vatRate, l.lineTotal, l.lineVat]
        );
      }
      return { id: inv.id, number, total: totals.total };
    });
    res.status(201).json({ ok: true, ...out });
  }));
  const loadInvoice = async (req) => {
    if (!UUID.test(String(req.params.id))) throw fail(404, "Invoice not found.");
    const inv = await db.oneOrNone(
      `select i.*, i.issue_date::text as issue_iso, i.due_date::text as due_iso, c.name as customer_name, c.email as customer_email, c.address as customer_address, c.vat_number as customer_vat,
              coalesce((select sum(amount) from church_sales_invoice_payments p where p.invoice_id = i.id),0)::numeric as paid
         from church_sales_invoices i join church_customers c on c.id = i.customer_id where i.id=$1 and i.church_id=$2`,
      [req.params.id, church(req)]
    );
    if (!inv) throw fail(404, "Invoice not found.");
    return inv;
  };
  // money received: other income (the invoice's category and fund), so the bank inbox can match it
  r.post("/admin/finance/invoices/:id/payments", requireStaff, wrap(async (req, res) => {
    const inv = await loadInvoice(req);
    if (inv.status === "VOIDED") throw fail(409, "This invoice is cancelled.");
    const amount = readMoney(req.body?.amount);
    const paidOn = isIsoDate(clean(req.body?.paidOn, 10)) ? clean(req.body?.paidOn, 10) : todayIso();
    const left = invoiceOutstanding(inv.total, inv.paid);
    if (!(amount > 0)) throw fail(422, "Give the amount received, in rand.");
    if (amount > left) throw fail(422, `That is more than is still owed (${randCents(left)}).`);
    await db.tx(async (t) => {
      const income = await t.one(
        `insert into church_income (church_id, amount, category, payer, description, reference, source, income_date, created_by) values ($1,$2,$3,$4,$5,$6,'INVOICE',$7,$8) returning id`,
        [inv.church_id, amount, inv.category, inv.customer_name, `Invoice ${inv.number}`, clean(req.body?.reference, 120) || inv.number, paidOn, req.user.id]
      );
      await t.none(
        "insert into church_sales_invoice_payments (church_id, invoice_id, paid_on, amount, reference, income_id, created_by) values ($1,$2,$3,$4,$5,$6,$7)",
        [inv.church_id, inv.id, paidOn, amount, clean(req.body?.reference, 120) || null, income.id, req.user.id]
      );
    });
    res.status(201).json({ ok: true, outstanding: invoiceOutstanding(inv.total, Number(inv.paid) + amount) });
  }));
  r.post("/admin/finance/invoices/:id/void", requireStaff, wrap(async (req, res) => {
    const inv = await loadInvoice(req);
    if (inv.status === "VOIDED") throw fail(409, "This invoice is already cancelled.");
    if (Number(inv.paid) > 0) throw fail(409, "Money has been received on this invoice, so it cannot be cancelled.");
    const reason = clean(req.body?.reason, 500);
    if (reason.length < 3) throw fail(422, "Say why it is cancelled.");
    await db.none("update church_sales_invoices set status='VOIDED', void_reason=$3 where id=$1 and church_id=$2", [inv.id, church(req), reason]);
    res.json({ ok: true });
  }));
  const invoiceHtml = async (inv) => {
    // the church's address under its name: a tax invoice must show the supplier's name, address and VAT number (founder 2026-11-11)
    const c = await db.oneOrNone("select name, logo_url, contact_email, address_line1, address_line2, city, province, postal_code from churches where id=$1", [inv.church_id]);
    const churchAddress = c ? [c.address_line1, c.address_line2, c.city, c.province, c.postal_code].map((x) => String(x || "").trim()).filter(Boolean).join(", ") : "";
    const vat = await vatSettings(inv.church_id);
    const lines = await db.manyOrNone("select description, quantity::float as q, unit_price::float as p, vat_rate::float as r, line_total::float as t, line_vat::float as v from church_sales_invoice_lines where invoice_id=$1", [inv.id]);
    const day = (iso) => new Date(String(iso) + "T12:00:00").toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });
    const left = invoiceOutstanding(inv.total, inv.paid);
    // new look (founder 2026-11-11): the shared print sheet; every line and VAT figure as before
    const kind = vat.registered ? "Tax invoice" : "Invoice";
    const initials = (String(c?.name || "C").replace(/[^A-Za-z0-9 ]+/g, " ").trim().split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]).join("") || "C").toUpperCase();
    return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${htmlEsc(inv.number)} · ${htmlEsc(c?.name || "")}</title>
<link rel="stylesheet" href="/assets/print-doc.css?v=c0960d67e820"></head><body class="doc-body">
<div class="doc-bar"><span>${kind} ${htmlEsc(inv.number)} for ${htmlEsc(inv.customer_name)}</span><button type="button" onclick="window.print()">Print or save PDF</button></div>
<main class="doc">
<header class="doc-head"><div class="doc-org">${/^(https?:\/\/|data:image\/)/i.test(String(c?.logo_url || c?.logoUrl || "")) ? `<span class="doc-mark logo"><img src="${htmlEsc(c.logo_url || c.logoUrl)}" alt=""></span>` : `<span class="doc-mark">${htmlEsc(initials)}</span>`}<div><b>${htmlEsc(c?.name || "")}</b><span>${churchAddress ? htmlEsc(churchAddress) : ""}${vat.registered && vat.vatNumber ? `${churchAddress ? " · " : ""}VAT ${htmlEsc(vat.vatNumber)}` : ""}${c?.contact_email ? ` · ${htmlEsc(c.contact_email)}` : ""}</span></div></div>
<div class="doc-what"><div class="doc-kind">${kind}</div><div class="doc-title">${htmlEsc(inv.number)}</div><div class="doc-meta">Dated ${day(inv.issue_iso)} · Due ${day(inv.due_iso)}</div></div></header>
${inv.status === "VOIDED" ? `<p class="doc-void">This invoice was cancelled.</p>` : ""}
<div class="doc-hero"><div><span>${Number(inv.paid) > 0 ? "Still owed" : "Total due"}</span><b>${randCents(Number(inv.paid) > 0 ? left : inv.total)}</b></div></div>
<div class="doc-facts c2"><div><span>Bill to</span><b>${htmlEsc(inv.customer_name)}${inv.customer_address ? `<br>${htmlEsc(inv.customer_address)}` : ""}${inv.customer_vat ? `<br>VAT ${htmlEsc(inv.customer_vat)}` : ""}</b></div><div><span>Pay by EFT with this reference</span><b>${htmlEsc(inv.number)}</b></div></div>
<section class="doc-sec"><table><thead><tr><th>Description</th><th class="num">Qty</th><th class="num">Price</th>${vat.registered ? '<th class="num">VAT</th>' : ""}<th class="num">Amount</th></tr></thead><tbody>
${lines.map((l) => `<tr><td>${htmlEsc(l.description)}</td><td class="num">${l.q}</td><td class="num">${randCents(l.p)}</td>${vat.registered ? `<td class="num">${l.r ? randCents(l.v) : "–"}</td>` : ""}<td class="num">${randCents(l.t)}</td></tr>`).join("")}
</tbody></table>
<table style="margin-top:6px"><tbody><tr><td></td><td class="num">Subtotal</td><td class="num" style="width:150px">${randCents(inv.subtotal)}</td></tr>
${vat.registered ? `<tr><td></td><td class="num">VAT (15%)</td><td class="num">${randCents(inv.vat)}</td></tr>` : ""}
<tr class="total"><td></td><td class="num">Total</td><td class="num">${randCents(inv.total)}</td></tr>
${Number(inv.paid) > 0 ? `<tr><td></td><td class="num">Received</td><td class="num">${randCents(inv.paid)}</td></tr><tr class="total"><td></td><td class="num">Still owed</td><td class="num">${randCents(left)}</td></tr>` : ""}</tbody></table></section>
<p class="doc-note">Please pay by EFT with <b>${htmlEsc(inv.number)}</b> as the reference.${inv.notes ? ` ${htmlEsc(inv.notes)}` : ""}</p>
<footer class="doc-foot"><span>${htmlEsc(c?.name || "")} · ${kind} ${htmlEsc(inv.number)}</span><span class="made">Made with Churpay</span></footer>
</main></body></html>`;
  };
  r.get("/admin/finance/invoices/:id/print", requireStaff, wrap(async (req, res) => {
    const inv = await loadInvoice(req);
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Cache-Control", "no-store");
    res.send(await invoiceHtml(inv));
  }));
  r.post("/admin/finance/invoices/:id/send", requireStaff, wrap(async (req, res) => {
    const inv = await loadInvoice(req);
    if (inv.status === "VOIDED") throw fail(409, "This invoice is cancelled.");
    const to = clean(req.body?.email, 160).toLowerCase() || inv.customer_email;
    if (!to || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to)) throw fail(422, "Give the customer's email address.");
    const c = await db.oneOrNone("select name, contact_email from churches where id=$1", [inv.church_id]);
    const lines = await db.manyOrNone("select description, line_total::float as t from church_sales_invoice_lines where invoice_id=$1", [inv.id]);
    const day = (iso) => new Date(String(iso) + "T12:00:00").toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });
    const mail = buildBrandedInfoEmail({
      subject: `Invoice ${inv.number} from ${c?.name || "the church"}`,
      recipientName: inv.customer_name,
      headline: `Invoice ${inv.number}`,
      intro: `${c?.name || "The church"} sends you this invoice.`,
      statusPill: "Invoice",
      details: [...lines.slice(0, 10).map((l) => [l.description, randCents(l.t)]), ["Total", randCents(inv.total)], ["Still owed", randCents(invoiceOutstanding(inv.total, inv.paid))], ["Due", day(inv.due_iso)], ["Pay by EFT, reference", inv.number]],
      notes: [inv.notes || "", c?.contact_email ? `Questions: ${c.contact_email}` : ""].filter(Boolean),
    });
    await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null, idempotencyKey: `sales-invoice-${inv.id}-${Date.now()}` });
    await db.none("update church_sales_invoices set sent_to=$2, sent_at=now() where id=$1", [inv.id, to]);
    res.json({ ok: true, sentTo: to });
  }));

  // ---- Remaining gaps batch D: VAT for a VAT-registered church ----
  r.get("/admin/finance/vat", requireStaff, wrap(async (req, res) => {
    const churchId = church(req);
    const settings = await vatSettings(churchId);
    const period = req.query?.from && isIsoDate(String(req.query.from)) && isIsoDate(String(req.query.to)) ? { from: String(req.query.from), to: String(req.query.to) } : vatPeriodFor(todayIso(), settings.periodMonths, settings.firstPeriodMonth);
    const [sales, purchases] = await Promise.all([
      db.manyOrNone(
        `select i.number as ref, i.issue_date::text as day, c.name as party, i.total::float as total, i.vat::float as vat
           from church_sales_invoices i join church_customers c on c.id = i.customer_id
          where i.church_id=$1 and i.status='ISSUED' and i.issue_date between $2::date and $3::date order by i.issue_date, i.number`,
        [churchId, period.from, period.to]
      ),
      // input VAT: expenses with VAT on a tax invoice, approved or confirmed by the bank (not pending, rejected or voided)
      db.manyOrNone(
        `select coalesce(e.reference, '') as ref, e.expense_date::text as day, coalesce(e.payee, 'Expense') as party, e.amount::float as total, e.vat_amount::float as vat
           from church_expenses e
          where e.church_id=$1 and coalesce(e.vat_amount,0) > 0 and upper(coalesce(e.status,'ACTIVE')) not in ('PENDING','SUBMITTED','REJECTED','VOIDED')
            and e.expense_date between $2::date and $3::date order by e.expense_date`,
        [churchId, period.from, period.to]
      ),
    ]);
    const sum = (rows, k) => rows.reduce((s2, r2) => s2 + Number(r2[k] || 0), 0);
    const summary = vatSummary({ outputVat: sum(sales, "vat"), salesInclVat: sum(sales, "total"), inputVat: sum(purchases, "vat"), purchasesInclVat: sum(purchases, "total") });
    if (String(req.query?.format || "") === "csv") {
      const q = (v) => { const t = String(v ?? ""); return /[",\n\r]/.test(t) ? `"${t.replace(/"/g, '""')}"` : t; };
      const rows = [["Kind", "Date", "Reference", "Customer or supplier", "Amount incl VAT", "VAT"], ...sales.map((x) => ["Sale", x.day, x.ref, x.party, x.total.toFixed(2), x.vat.toFixed(2)]), ...purchases.map((x) => ["Purchase", x.day, x.ref, x.party, x.total.toFixed(2), x.vat.toFixed(2)]),
        [], ["Output VAT", "", "", "", summary.salesInclVat.toFixed(2), summary.outputVat.toFixed(2)], ["Input VAT", "", "", "", summary.purchasesInclVat.toFixed(2), summary.inputVat.toFixed(2)], [summary.payable ? "VAT payable to SARS" : "VAT refund due", "", "", "", "", Math.abs(summary.net).toFixed(2)]];
      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader("Content-Disposition", `attachment; filename="vat-${period.from}-to-${period.to}.csv"`);
      return res.send(`\ufeff${rows.map((r2) => r2.map(q).join(",")).join("\r\n")}\r\n`);
    }
    res.json({ settings, period, summary, sales, purchases, canEdit: LOCK_ROLES.has(role(req)) });
  }));
  r.put("/admin/finance/vat", requireStaff, wrap(async (req, res) => {
    const b = req.body || {};
    const registered = b.registered === true || b.registered === "true";
    const vatNumber = clean(b.vatNumber, 20).replace(/\s+/g, "");
    if (registered && !/^4\d{9}$/.test(vatNumber)) throw fail(422, "A South African VAT number has 10 digits and starts with 4.");
    const months = [1, 2, 4, 6, 12].includes(Number(b.periodMonths)) ? Number(b.periodMonths) : 2;
    const first = Math.min(12, Math.max(1, Math.round(Number(b.firstPeriodMonth) || 1)));
    await db.none(
      `insert into church_vat_settings (church_id, registered, vat_number, period_months, first_period_month, updated_by, updated_at) values ($1,$2,$3,$4,$5,$6,now())
       on conflict (church_id) do update set registered=excluded.registered, vat_number=excluded.vat_number, period_months=excluded.period_months, first_period_month=excluded.first_period_month, updated_by=excluded.updated_by, updated_at=now()`,
      [church(req), registered, vatNumber || null, months, first, req.user.id]
    );
    res.json({ ok: true, settings: await vatSettings(church(req)) });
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
