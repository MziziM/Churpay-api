// Purchase, step 1 (founder 2026-10-27): ask to buy, quotes, approval by amount, the order sent to the supplier.
// Money › Purchase in the portal (public/admin/beta-purchase.js). Rules in src/purchase-rules.js.
// Included on Church+; a Growth church needs the Purchase add-on (R199 a month), which the owner switches on.
import express from "express";
import { resolveChurchPlatformFeeConfig, normalizePlatformFeeTierCode } from "./platform-fees.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import {
  PURCHASE_ADDON,
  purchaseSettings,
  quotesNeeded,
  approvalSteps,
  nextStep,
  rolesForStep,
  splitWarning,
  formatRef,
  STEP_LABELS,
} from "./purchase-rules.js";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const clean = (v, max = 500) => String(v ?? "").trim().slice(0, max);
const money = (v) => {
  // typed money: a comma is the cents separator (feedback_sa_money_comma)
  const s = String(v ?? "").trim().replace(/\s+/g, "").replace(/^R/i, "");
  const n = Number(s.includes(",") && !s.includes(".") ? s.replace(",", ".") : s.replace(/,/g, ""));
  return Number.isFinite(n) ? Math.round(n * 100) / 100 : NaN;
};
const rand = (n) => "R" + Math.round(Number(n) || 0).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, " ");
const randCents = (n) => {
  const [whole, cents] = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split(".");
  return "R" + Number(whole).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, " ") + "," + cents;
};
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const ASK_ROLES = new Set(["admin", "finance", "accountant", "pastor", "secretary", "kids_team", "connect_group_leader", "comms", "prayer_team_lead"]);
const OFFICE_ROLES = new Set(["admin", "finance", "accountant"]);
const MAX_FILE_BYTES = 4 * 1024 * 1024;

/** INCLUDED (Church+), ADDON (Growth with the add-on), ADDON_REQUESTED, ADDON_AVAILABLE (Growth), UPGRADE (Starter). */
export async function purchaseAccess(db, churchId) {
  const fee = await resolveChurchPlatformFeeConfig(db, churchId).catch(() => null);
  const tier = normalizePlatformFeeTierCode(fee?.tierCode);
  if (tier === "CHURCH_PLUS" || tier === "ENTERPRISE") return { state: "INCLUDED", tier };
  if (tier !== "GROWTH") return { state: "UPGRADE", tier };
  const addon = await db.oneOrNone("select status, billing from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  if (addon?.status === "ACTIVE") return { state: "ADDON", tier, billing: addon.billing };
  return { state: addon?.status === "REQUESTED" ? "ADDON_REQUESTED" : "ADDON_AVAILABLE", tier };
}
const canUse = (access) => access.state === "INCLUDED" || access.state === "ADDON";

export function createPurchaseRouter({ db, requireStaff }) {
  const r = express.Router();
  const church = (req) => req.user.church_id || req.user.churchId;
  const role = (req) => String(req.user?.role || "").toLowerCase();
  const wrap = (fn) => async (req, res) => {
    try {
      if (!church(req)) throw fail(400, "Sign in to a church first.");
      await fn(req, res);
    } catch (e) {
      const status = e.status || (e.code === "23505" ? 409 : 500);
      if (status === 500) console.error("[purchase]", e.message, e.stack);
      res.status(status).json({
        error: status === 500 ? "Could not complete that. Please try again." : e.status ? e.message : "That already exists.",
        code: e.code || undefined,
      });
    }
  };
  const route = (method, path, fn, { write = true } = {}) =>
    r[method](path, requireStaff, wrap(async (req, res) => {
      if (write) {
        const access = await purchaseAccess(db, church(req));
        if (!canUse(access)) throw fail(403, access.state === "UPGRADE" ? "Purchase is on Church+, or Growth with the Purchase add-on." : "Purchase is an add-on on Growth. Ask Churpay to switch it on.", "PURCHASE_NOT_ON");
      }
      await fn(req, res);
    }));
  const log = (t, req, action, { requestId = null, supplierId = null, detail = {} } = {}) =>
    t.none("insert into church_purchase_events (church_id, request_id, supplier_id, action, member_pk, detail) values ($1,$2,$3,$4,$5,$6::jsonb)", [church(req), requestId, supplierId, action, req.user.id, JSON.stringify(detail)]);
  const nextNumber = async (t, churchId, kind) => {
    const year = new Date().getFullYear();
    const row = await t.one(
      `insert into church_purchase_counters (church_id, kind, year, last_value) values ($1,$2,$3,1)
       on conflict (church_id, kind, year) do update set last_value = church_purchase_counters.last_value + 1
       returning last_value`,
      [churchId, kind, year]
    );
    return formatRef(kind === "ORDER" ? "PO" : "PR", year, row.last_value);
  };
  const loadSettings = async (churchId) => purchaseSettings(await db.oneOrNone("select * from church_purchase_settings where church_id=$1", [churchId]));
  const loadRequest = async (t, req, id) => {
    if (!UUID.test(String(id))) throw fail(404, "That purchase was not found.");
    const row = await t.oneOrNone("select * from church_purchase_requests where id=$1 and church_id=$2", [id, church(req)]);
    if (!row) throw fail(404, "That purchase was not found.");
    return row;
  };
  const amountOf = async (t, request) => {
    if (!request.chosen_quote_id) return Number(request.estimate);
    const q = await t.oneOrNone("select amount from church_purchase_quotes where id=$1", [request.chosen_quote_id]);
    return Number(q?.amount || request.estimate);
  };

  // ---- the page ----
  route("get", "/admin/purchase", async (req, res) => {
    const churchId = church(req);
    const access = await purchaseAccess(db, churchId);
    const base = { access: { ...access, priceMonthlyCents: PURCHASE_ADDON.monthlyCents, priceAnnualCents: PURCHASE_ADDON.annualCents }, me: { id: req.user.id, role: role(req) } };
    if (!canUse(access)) return res.json({ ...base, settings: await loadSettings(churchId), suppliers: [], requests: [] });
    const [settings, suppliers, requests, quotes, approvals, orders, ministries, categories, pastors] = await Promise.all([
      loadSettings(churchId),
      db.any(
        `select id, name, cipc_number as "cipcNumber", contact_name as "contactName", phone, email, category, notes,
                bank_name as "bankName", right(coalesce(bank_account_number,''), 4) as "bankLast4", bank_branch_code as "bankBranchCode",
                bank_account_holder as "bankAccountHolder", bank_confirmed_at as "bankConfirmedAt", bank_entered_by as "bankEnteredBy",
                pending_bank is not null as "bankChangePending", pending_bank->>'bankName' as "pendingBankName",
                right(coalesce(pending_bank->>'accountNumber',''), 4) as "pendingBankLast4", pending_bank_by as "pendingBankBy", pending_bank_at as "pendingBankAt"
           from church_suppliers where church_id=$1 and active order by lower(name)`,
        [churchId]
      ),
      db.any(
        `select r.id, r.ref, r.title, r.details, r.reason, r.ministry_id as "ministryId", m.name as "ministryName", r.category, r.estimate::float as estimate,
                r.needed_by as "neededBy", r.emergency, r.status, r.requested_by as "requestedBy", p.full_name as "requestedByName",
                r.chosen_quote_id as "chosenQuoteId", r.choose_reason as "chooseReason", r.one_quote_reason as "oneQuoteReason", r.split_note as "splitNote",
                r.council_minute as "councilMinute", r.council_date as "councilDate", r.submitted_at as "submittedAt", r.approved_at as "approvedAt",
                r.rejected_reason as "rejectedReason", r.created_at as "createdAt"
           from church_purchase_requests r
           left join church_ministries m on m.id = r.ministry_id
           left join members p on p.id = r.requested_by
          where r.church_id=$1 and (r.status not in ('REJECTED','CANCELLED','ORDERED') or r.updated_at > now() - interval '120 days')
          order by r.created_at desc limit 300`,
        [churchId]
      ),
      db.any(
        `select q.id, q.request_id as "requestId", q.supplier_id as "supplierId", s.name as "supplierName", q.amount::float as amount,
                q.delivery_days as "deliveryDays", q.note, q.filename, q.created_at as "createdAt"
           from church_purchase_quotes q join church_suppliers s on s.id = q.supplier_id
          where q.church_id=$1 order by q.amount`,
        [churchId]
      ),
      db.any(
        `select a.request_id as "requestId", a.step, a.decision, a.member_pk as "memberId", p.full_name as "memberName", a.note, a.created_at as "createdAt"
           from church_purchase_approvals a left join members p on p.id = a.member_pk where a.church_id=$1 order by a.created_at`,
        [churchId]
      ),
      db.any(
        `select o.request_id as "requestId", o.po_number as "poNumber", o.amount::float as amount, o.status, o.sent_to as "sentTo", o.sent_at as "sentAt", s.name as "supplierName"
           from church_purchase_orders o join church_suppliers s on s.id = o.supplier_id where o.church_id=$1`,
        [churchId]
      ),
      db.any("select id, name from church_ministries where church_id=$1 and active order by lower(name)", [churchId]).catch(() => []),
      db.any(
        `select category, budget_amount::float as budget from church_expense_budgets
          where church_id=$1 and period_month = date_trunc('month', current_date)::date order by lower(category)`,
        [churchId]
      ).catch(() => []),
      db.oneOrNone("select count(*)::int as n from members where church_id=$1 and lower(role)='pastor'", [churchId]),
    ]);
    // this month's spend and what open orders hold, per budget category
    const spent = await db.any(
      `select lower(category) as k, sum(amount)::float as total from church_expenses
        where church_id=$1 and coalesce(status,'ACTIVE') <> 'VOIDED' and date_trunc('month', expense_date) = date_trunc('month', current_date)
        group by 1`,
      [churchId]
    ).catch(() => []);
    const held = await db.any(
      "select lower(category) as k, sum(amount)::float as total from church_purchase_orders where church_id=$1 and status='SENT' group by 1",
      [churchId]
    );
    const byKey = (rows) => Object.fromEntries(rows.map((x) => [x.k, x.total]));
    const spentBy = byKey(spent), heldBy = byKey(held);
    const budgets = categories.map((b) => ({ category: b.category, budget: b.budget, spent: spentBy[String(b.category).toLowerCase()] || 0, held: heldBy[String(b.category).toLowerCase()] || 0 }));
    const group = (rows) => rows.reduce((m, x) => ((m[x.requestId] = m[x.requestId] || []).push(x), m), {});
    const qBy = group(quotes), aBy = group(approvals), oBy = Object.fromEntries(orders.map((o) => [o.requestId, o]));
    const churchHasPastor = (pastors?.n || 0) > 0;
    const others = await db.oneOrNone(`select count(*)::int as n from members where church_id=$1 and id <> $2 and lower(role) in ('admin','finance','accountant','pastor') and deleted_at is null`, [churchId, req.user.id]).catch(() => null);
    const out = requests.map((x) => {
      const amount = x.chosenQuoteId ? (qBy[x.id] || []).find((q) => q.id === x.chosenQuoteId)?.amount || x.estimate : x.estimate;
      const approved = (aBy[x.id] || []).filter((a) => a.decision === "APPROVED").map((a) => a.step);
      const waiting = x.status === "AWAITING_APPROVAL" ? nextStep(amount, approved, settings) : null;
      return {
        ...x,
        amount,
        quotes: qBy[x.id] || [],
        approvals: aBy[x.id] || [],
        order: oBy[x.id] || null,
        quotesNeeded: quotesNeeded(amount, settings),
        steps: approvalSteps(amount, settings),
        waitingFor: waiting,
        waitingRoles: waiting ? rolesForStep(waiting, { churchHasPastor }) : [],
      };
    });
    res.json({ ...base, settings, suppliers, requests: out, ministries, budgets, churchHasPastor, soleApprover: (others?.n ?? 1) === 0, stepLabels: STEP_LABELS });
  }, { write: false });

  // A Growth church asks Churpay to switch the add-on on; the owner sees it on the church and switches it on.
  route("post", "/admin/purchase/addon-request", async (req, res) => {
    const access = await purchaseAccess(db, church(req));
    if (access.state !== "ADDON_AVAILABLE" && access.state !== "ADDON_REQUESTED") throw fail(409, access.state === "UPGRADE" ? "Purchase needs Growth or Church+ first." : "Purchase is already on.");
    const billing = req.body?.billing === "ANNUAL" ? "ANNUAL" : "MONTHLY";
    await db.none(
      `insert into church_addons (church_id, code, status, billing, requested_at, requested_by, updated_at) values ($1,'PURCHASE','REQUESTED',$2,now(),$3,now())
       on conflict (church_id, code) do update set status='REQUESTED', billing=excluded.billing, requested_at=now(), requested_by=excluded.requested_by, updated_at=now()`,
      [church(req), billing, req.user.id]
    );
    const c = await db.oneOrNone("select name from churches where id=$1", [church(req)]);
    const price = billing === "ANNUAL" ? "R1 990 a year" : "R199 a month";
    await sendEmail({
      to: process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "support@churpay.com",
      subject: `Purchase add-on asked for: ${c?.name || "a church"}`,
      text: `${c?.name || "A church"} asked for the Purchase add-on (${price}). Switch it on from the owner portal: Churches › ${c?.name || "the church"} › Purchase add-on.`,
      html: `<p><b>${(c?.name || "A church").replace(/</g, "&lt;")}</b> asked for the Purchase add-on (${price}).</p><p>Switch it on from the owner portal: Churches › the church › Purchase add-on.</p>`,
      idempotencyKey: `purchase-addon-${church(req)}-${new Date().toISOString().slice(0, 10)}`,
    }).catch((e) => console.error("[purchase] add-on email failed", e?.message || e));
    res.json({ ok: true, state: "ADDON_REQUESTED" });
  }, { write: false });

  route("put", "/admin/purchase/settings", async (req, res) => {
    if (!["admin", "finance", "accountant"].includes(role(req))) throw fail(403, "Only the treasurer or an admin can change the amounts.");
    const s = { quoteFrom: money(req.body?.quoteFrom), pastorFrom: money(req.body?.pastorFrom), councilFrom: money(req.body?.councilFrom) };
    if (Object.values(s).some((v) => !Number.isFinite(v) || v < 0)) throw fail(422, "Type each amount in rand, like 2000.");
    if (!(s.quoteFrom <= s.pastorFrom && s.pastorFrom <= s.councilFrom)) throw fail(422, "The amounts must go up: quotes, then pastor, then council.");
    await db.tx(async (t) => {
      await t.none(
        `insert into church_purchase_settings (church_id, quote_from, pastor_from, council_from, updated_by, updated_at) values ($1,$2,$3,$4,$5,now())
         on conflict (church_id) do update set quote_from=excluded.quote_from, pastor_from=excluded.pastor_from, council_from=excluded.council_from, updated_by=excluded.updated_by, updated_at=now()`,
        [church(req), s.quoteFrom, s.pastorFrom, s.councilFrom, req.user.id]
      );
      await log(t, req, "SETTINGS_CHANGED", { detail: s });
    });
    res.json({ ok: true, settings: s });
  });

  // ---- suppliers ----
  const supplierFields = (b) => ({
    name: clean(b?.name, 120),
    cipc: clean(b?.cipcNumber, 40) || null,
    contact: clean(b?.contactName, 120) || null,
    phone: clean(b?.phone, 40) || null,
    email: clean(b?.email, 160).toLowerCase() || null,
    category: clean(b?.category, 80) || null,
    notes: clean(b?.notes, 1000) || null,
  });
  const bankFields = (b) => {
    const bank = { bankName: clean(b?.bankName, 80), accountNumber: clean(b?.accountNumber, 30).replace(/\s+/g, ""), branchCode: clean(b?.branchCode, 12).replace(/\s+/g, ""), accountHolder: clean(b?.accountHolder, 120) };
    if (!bank.bankName && !bank.accountNumber) return null;
    if (!bank.bankName || !/^\d{6,16}$/.test(bank.accountNumber) || !bank.accountHolder) throw fail(422, "Give the bank, the account number (digits only) and the account holder, as on the supplier's bank letter.");
    return bank;
  };
  route("post", "/admin/purchase/suppliers", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office can add suppliers.");
    const f = supplierFields(req.body);
    if (!f.name) throw fail(422, "Give the supplier's name.");
    if (f.email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(f.email)) throw fail(422, "That email address does not look right.");
    const bank = bankFields(req.body);
    const row = await db.tx(async (t) => {
      const s = await t.one(
        `insert into church_suppliers (church_id, name, cipc_number, contact_name, phone, email, category, notes, pending_bank, pending_bank_by, pending_bank_at, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12) returning id`,
        [church(req), f.name, f.cipc, f.contact, f.phone, f.email, f.category, f.notes, bank ? JSON.stringify(bank) : null, bank ? req.user.id : null, bank ? new Date() : null, req.user.id]
      );
      await log(t, req, "SUPPLIER_ADDED", { supplierId: s.id, detail: { name: f.name, bankGiven: !!bank } });
      return s;
    });
    res.status(201).json({ ok: true, id: row.id });
  });
  route("patch", "/admin/purchase/suppliers/:id", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office can change suppliers.");
    if (!UUID.test(req.params.id)) throw fail(404, "Supplier not found.");
    const f = supplierFields(req.body);
    if (!f.name) throw fail(422, "Give the supplier's name.");
    const n = await db.tx(async (t) => {
      const r2 = await t.result(
        `update church_suppliers set name=$3, cipc_number=$4, contact_name=$5, phone=$6, email=$7, category=$8, notes=$9, updated_at=now() where id=$1 and church_id=$2 and active`,
        [req.params.id, church(req), f.name, f.cipc, f.contact, f.phone, f.email, f.category, f.notes]
      );
      if (r2.rowCount) await log(t, req, "SUPPLIER_CHANGED", { supplierId: req.params.id, detail: { name: f.name } });
      return r2.rowCount;
    });
    if (!n) throw fail(404, "Supplier not found.");
    res.json({ ok: true });
  });
  // A new or changed bank account waits until a second person confirms it from the bank letter.
  route("post", "/admin/purchase/suppliers/:id/bank", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "Only the treasurer or an admin can give a supplier's bank account.");
    if (!UUID.test(req.params.id)) throw fail(404, "Supplier not found.");
    const bank = bankFields(req.body);
    if (!bank) throw fail(422, "Give the bank, the account number and the account holder.");
    await db.tx(async (t) => {
      const r2 = await t.result("update church_suppliers set pending_bank=$3::jsonb, pending_bank_by=$4, pending_bank_at=now(), updated_at=now() where id=$1 and church_id=$2 and active", [req.params.id, church(req), JSON.stringify(bank), req.user.id]);
      if (!r2.rowCount) throw fail(404, "Supplier not found.");
      await log(t, req, "SUPPLIER_BANK_GIVEN", { supplierId: req.params.id, detail: { bankName: bank.bankName, last4: bank.accountNumber.slice(-4) } });
    });
    res.json({ ok: true });
  });
  route("post", "/admin/purchase/suppliers/:id/bank/confirm", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office can confirm a bank account.");
    if (!UUID.test(req.params.id)) throw fail(404, "Supplier not found.");
    const s = await db.oneOrNone("select id, name, pending_bank, pending_bank_by from church_suppliers where id=$1 and church_id=$2 and active", [req.params.id, church(req)]);
    if (!s) throw fail(404, "Supplier not found.");
    if (!s.pending_bank) throw fail(409, "There is no new bank account waiting.");
    if (s.pending_bank_by === req.user.id) {
      const others = await db.one(`select count(*)::int as n from members where church_id=$1 and id <> $2 and lower(role) in ('admin','finance','accountant','pastor') and deleted_at is null`, [church(req), req.user.id]).catch(() => ({ n: 1 }));
      if (others.n > 0) throw fail(403, "Someone else must confirm a bank account you typed in.", "SECOND_PERSON");
    }
    const b = s.pending_bank;
    await db.tx(async (t) => {
      await t.none(
        `update church_suppliers set bank_name=$3, bank_account_number=$4, bank_branch_code=$5, bank_account_holder=$6, bank_entered_by=pending_bank_by,
                bank_confirmed_by=$7, bank_confirmed_at=now(), pending_bank=null, pending_bank_by=null, pending_bank_at=null, updated_at=now()
          where id=$1 and church_id=$2`,
        [s.id, church(req), b.bankName, b.accountNumber, b.branchCode || null, b.accountHolder, req.user.id]
      );
      await log(t, req, "SUPPLIER_BANK_CONFIRMED", { supplierId: s.id, detail: { bankName: b.bankName, last4: String(b.accountNumber).slice(-4), sameStaff: s.pending_bank_by === req.user.id } });
    });
    res.json({ ok: true });
  });
  route("delete", "/admin/purchase/suppliers/:id", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "Only the treasurer or an admin can remove a supplier.");
    if (!UUID.test(req.params.id)) throw fail(404, "Supplier not found.");
    await db.tx(async (t) => {
      const r2 = await t.result("update church_suppliers set active=false, updated_at=now() where id=$1 and church_id=$2 and active", [req.params.id, church(req)]);
      if (!r2.rowCount) throw fail(404, "Supplier not found.");
      await log(t, req, "SUPPLIER_REMOVED", { supplierId: req.params.id });
    });
    res.json({ ok: true });
  });

  // ---- asks ----
  route("post", "/admin/purchase/requests", async (req, res) => {
    if (!ASK_ROLES.has(role(req))) throw fail(403, "Ask a ministry leader or the church office to ask for this.");
    const title = clean(req.body?.title, 160);
    const estimate = money(req.body?.estimate);
    if (!title) throw fail(422, "Say what you need to buy.");
    if (!(estimate > 0)) throw fail(422, "Give about how much it costs, in rand.");
    const ministryId = UUID.test(String(req.body?.ministryId || "")) ? req.body.ministryId : null;
    const neededBy = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.neededBy || "")) ? req.body.neededBy : null;
    const row = await db.tx(async (t) => {
      const ref = await nextNumber(t, church(req), "REQUEST");
      const x = await t.one(
        `insert into church_purchase_requests (church_id, ref, title, details, reason, ministry_id, category, estimate, needed_by, emergency, requested_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) returning id, ref`,
        [church(req), ref, title, clean(req.body?.details, 2000) || null, clean(req.body?.reason, 1000) || null, ministryId, clean(req.body?.category, 80) || null, estimate, neededBy, req.body?.emergency === true, req.user.id]
      );
      await log(t, req, "ASKED", { requestId: x.id, detail: { ref, title, estimate } });
      return x;
    });
    res.status(201).json({ ok: true, id: row.id, ref: row.ref });
  });

  route("post", "/admin/purchase/requests/:id/quotes", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office adds quotes.");
    const x = await loadRequest(db, req, req.params.id);
    if (x.status !== "QUOTING") throw fail(409, "Quotes can only be added before it goes for approval.");
    const supplierId = String(req.body?.supplierId || "");
    if (!UUID.test(supplierId)) throw fail(422, "Choose the supplier.");
    const s = await db.oneOrNone("select id from church_suppliers where id=$1 and church_id=$2 and active", [supplierId, church(req)]);
    if (!s) throw fail(422, "Choose a supplier from the list.");
    const amount = money(req.body?.amount);
    if (!(amount > 0)) throw fail(422, "Give the quoted price, in rand.");
    const days = req.body?.deliveryDays === "" || req.body?.deliveryDays == null ? null : Math.round(Number(req.body.deliveryDays));
    if (days != null && !(days >= 0 && days <= 365)) throw fail(422, "Delivery days must be between 0 and 365.");
    let file = null;
    if (req.body?.file?.data) {
      const buf = Buffer.from(String(req.body.file.data).replace(/^data:[^,]*,/, ""), "base64");
      if (!buf.length || buf.length > MAX_FILE_BYTES) throw fail(422, "Attach a PDF or photo under 4 MB.");
      const mime = clean(req.body.file.type, 80) || "application/octet-stream";
      if (!/^(application\/pdf|image\/(png|jpe?g|webp|heic))$/i.test(mime)) throw fail(422, "Attach the quote as a PDF or a photo.");
      file = { name: clean(req.body.file.name, 160) || "quote", mime, buf };
    }
    const dup = await db.oneOrNone("select id from church_purchase_quotes where request_id=$1 and supplier_id=$2", [x.id, supplierId]);
    if (dup) throw fail(409, "That supplier already has a quote on this ask. Remove it first to replace it.");
    const q = await db.tx(async (t) => {
      const row = await t.one(
        `insert into church_purchase_quotes (church_id, request_id, supplier_id, amount, delivery_days, note, filename, mime_type, document, added_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id`,
        [church(req), x.id, supplierId, amount, days, clean(req.body?.note, 500) || null, file?.name || null, file?.mime || null, file?.buf || null, req.user.id]
      );
      await log(t, req, "QUOTE_ADDED", { requestId: x.id, supplierId, detail: { amount, file: !!file } });
      return row;
    });
    res.status(201).json({ ok: true, id: q.id });
  });
  route("delete", "/admin/purchase/requests/:id/quotes/:quoteId", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office removes quotes.");
    const x = await loadRequest(db, req, req.params.id);
    if (x.status !== "QUOTING") throw fail(409, "Quotes can only be removed before it goes for approval.");
    if (!UUID.test(req.params.quoteId)) throw fail(404, "Quote not found.");
    await db.tx(async (t) => {
      const r2 = await t.result("delete from church_purchase_quotes where id=$1 and request_id=$2 and church_id=$3", [req.params.quoteId, x.id, church(req)]);
      if (!r2.rowCount) throw fail(404, "Quote not found.");
      await log(t, req, "QUOTE_REMOVED", { requestId: x.id });
    });
    res.json({ ok: true });
  });
  route("get", "/admin/purchase/requests/:id/quotes/:quoteId/file", async (req, res) => {
    await loadRequest(db, req, req.params.id);
    if (!UUID.test(req.params.quoteId)) throw fail(404, "Quote not found.");
    const q = await db.oneOrNone("select filename, mime_type, document from church_purchase_quotes where id=$1 and request_id=$2 and church_id=$3 and document is not null", [req.params.quoteId, req.params.id, church(req)]);
    if (!q) throw fail(404, "This quote has no file.");
    res.setHeader("Content-Type", q.mime_type || "application/octet-stream");
    res.setHeader("Content-Disposition", `inline; filename="${String(q.filename || "quote").replace(/[^\w.\- ]+/g, "_")}"`);
    res.send(q.document);
  });

  route("post", "/admin/purchase/requests/:id/submit", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office sends an ask for approval.");
    const x = await loadRequest(db, req, req.params.id);
    if (x.status !== "QUOTING") throw fail(409, "This ask has already gone for approval.");
    const settings = await loadSettings(church(req));
    const quotes = await db.any("select id, supplier_id, amount::float as amount from church_purchase_quotes where request_id=$1 order by amount", [x.id]);
    if (!quotes.length) throw fail(422, "Add at least one quote first.");
    const chosenId = String(req.body?.chosenQuoteId || quotes[0].id);
    const chosen = quotes.find((q) => q.id === chosenId);
    if (!chosen) throw fail(422, "Choose one of the quotes.");
    const needed = quotesNeeded(chosen.amount, settings);
    const oneQuoteReason = clean(req.body?.oneQuoteReason, 500);
    if (quotes.length < needed && !oneQuoteReason) throw fail(422, `A purchase of ${rand(chosen.amount)} needs ${needed} quotes. Add more, or say why there are fewer (for example, only one supplier in town).`, "QUOTES_NEEDED");
    const chooseReason = clean(req.body?.chooseReason, 500);
    if (chosen.amount > quotes[0].amount && !chooseReason) throw fail(422, "Say why you chose a quote that is not the cheapest.", "REASON_NEEDED");
    const recent = await db.any(
      `select coalesce(q.amount, r.estimate)::float as amount from church_purchase_requests r
         join church_purchase_quotes q on q.id = r.chosen_quote_id
        where r.church_id=$1 and r.id <> $2 and q.supplier_id=$3 and r.status in ('AWAITING_APPROVAL','APPROVED','ORDERED') and r.submitted_at > now() - interval '30 days'`,
      [church(req), x.id, chosen.supplier_id]
    );
    const split = splitWarning(chosen.amount, recent, settings);
    await db.tx(async (t) => {
      await t.none(
        `update church_purchase_requests set status='AWAITING_APPROVAL', chosen_quote_id=$2, choose_reason=$3, one_quote_reason=$4, split_note=$5, submitted_at=now(), updated_at=now() where id=$1`,
        [x.id, chosen.id, chooseReason || null, quotes.length < needed ? oneQuoteReason : null, split || null]
      );
      await log(t, req, "SENT_FOR_APPROVAL", { requestId: x.id, supplierId: chosen.supplier_id, detail: { amount: chosen.amount, quotes: quotes.length, split: split || null } });
    });
    res.json({ ok: true, steps: approvalSteps(chosen.amount, settings), splitNote: split || null });
  });

  route("post", "/admin/purchase/requests/:id/decide", async (req, res) => {
    const x = await loadRequest(db, req, req.params.id);
    if (x.status !== "AWAITING_APPROVAL") throw fail(409, "This ask is not waiting for approval.");
    const decision = req.body?.decision === "REJECT" ? "REJECTED" : req.body?.decision === "APPROVE" ? "APPROVED" : null;
    if (!decision) throw fail(422, "Approve or decline.");
    const settings = await loadSettings(church(req));
    const amount = await amountOf(db, x);
    const approved = (await db.any("select step from church_purchase_approvals where request_id=$1 and decision='APPROVED'", [x.id])).map((a) => a.step);
    const step = nextStep(amount, approved, settings);
    if (!step) throw fail(409, "Every step is already approved.");
    const pastors = await db.one("select count(*)::int as n from members where church_id=$1 and lower(role)='pastor'", [church(req)]);
    if (!rolesForStep(step, { churchHasPastor: pastors.n > 0 }).includes(role(req))) throw fail(403, `This step is for the ${STEP_LABELS[step].toLowerCase()}.`, "NOT_YOUR_STEP");
    const alreadyThisPerson = await db.oneOrNone("select 1 from church_purchase_approvals where request_id=$1 and member_pk=$2 and decision='APPROVED'", [x.id, req.user.id]);
    if (decision === "APPROVED") {
      if (req.body?.notRelated !== true) throw fail(422, "Confirm you are not related to the supplier and gain nothing from this.", "DECLARE");
      if (x.requested_by === req.user.id || alreadyThisPerson) {
        const others = await db.one(
          `select count(*)::int as n from members where church_id=$1 and id <> $2 and lower(role) = any($3) and deleted_at is null`,
          [church(req), req.user.id, rolesForStep(step, { churchHasPastor: pastors.n > 0 })]
        ).catch(() => ({ n: 1 }));
        if (others.n > 0) throw fail(403, x.requested_by === req.user.id ? "You asked for this, so someone else must approve it." : "You already approved a step. Someone else gives this one.", "SECOND_PERSON");
      }
      if (step === "COUNCIL" && !clean(req.body?.councilMinute, 500)) throw fail(422, "Give the meeting and minute where the council or committee said yes.");
    }
    const note = clean(req.body?.note, 1000) || null;
    if (decision === "REJECTED" && !note) throw fail(422, "Say why, so the person who asked knows.");
    const done = await db.tx(async (t) => {
      await t.none(
        "insert into church_purchase_approvals (church_id, request_id, step, decision, member_pk, not_related, note) values ($1,$2,$3,$4,$5,$6,$7)",
        [church(req), x.id, step, decision, req.user.id, req.body?.notRelated === true, note]
      );
      if (step === "COUNCIL" && decision === "APPROVED") {
        const date = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.councilDate || "")) ? req.body.councilDate : null;
        await t.none("update church_purchase_requests set council_minute=$2, council_date=$3 where id=$1", [x.id, clean(req.body.councilMinute, 500), date]);
      }
      const finished = decision === "APPROVED" && !nextStep(amount, [...approved, step], settings);
      if (decision === "REJECTED") await t.none("update church_purchase_requests set status='REJECTED', rejected_reason=$2, updated_at=now() where id=$1", [x.id, note]);
      else if (finished) await t.none("update church_purchase_requests set status='APPROVED', approved_at=now(), updated_at=now() where id=$1", [x.id]);
      else await t.none("update church_purchase_requests set updated_at=now() where id=$1", [x.id]);
      await log(t, req, decision === "APPROVED" ? "STEP_APPROVED" : "DECLINED", { requestId: x.id, detail: { step, amount } });
      return finished;
    });
    res.json({ ok: true, step, approved: done, status: decision === "REJECTED" ? "REJECTED" : done ? "APPROVED" : "AWAITING_APPROVAL" });
  });

  route("post", "/admin/purchase/requests/:id/order", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "Only the treasurer or an admin sends the order.");
    const x = await loadRequest(db, req, req.params.id);
    if (x.status !== "APPROVED") throw fail(409, "Only an approved purchase can be ordered.");
    const q = await db.oneOrNone(
      `select q.amount::float as amount, q.note, s.id as supplier_id, s.name, s.email, s.contact_name from church_purchase_quotes q join church_suppliers s on s.id=q.supplier_id where q.id=$1`,
      [x.chosen_quote_id]
    );
    if (!q) throw fail(409, "The chosen quote is missing.");
    const to = clean(req.body?.email, 160).toLowerCase() || q.email;
    if (to && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to)) throw fail(422, "That email address does not look right.");
    const c = await db.oneOrNone("select name, contact_email from churches where id=$1", [church(req)]);
    const order = await db.tx(async (t) => {
      const po = await nextNumber(t, church(req), "ORDER");
      await t.none(
        `insert into church_purchase_orders (church_id, request_id, po_number, supplier_id, amount, category, sent_to, sent_at, created_by) values ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
        [church(req), x.id, po, q.supplier_id, q.amount, x.category, to || null, to ? new Date() : null, req.user.id]
      );
      await t.none("update church_purchase_requests set status='ORDERED', updated_at=now() where id=$1", [x.id]);
      await log(t, req, "ORDERED", { requestId: x.id, supplierId: q.supplier_id, detail: { po, amount: q.amount, sentTo: to || null } });
      return { po };
    });
    let emailed = false;
    if (to) {
      const mail = buildBrandedInfoEmail({
        subject: `Purchase order ${order.po} from ${c?.name || "a church"}`,
        recipientName: q.contact_name || q.name,
        headline: `Order ${order.po}`,
        intro: `${c?.name || "The church"} is ordering from ${q.name}, as quoted.`,
        statusPill: "Purchase order",
        details: [
          ["Order number", order.po],
          ["What", x.title],
          ["Amount", randCents(q.amount)],
          ["Needed by", x.needed_by ? new Date(x.needed_by).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" }) : "As agreed"],
          ["Church", c?.name || ""],
        ],
        notes: [`Please put ${order.po} on your invoice and delivery note.`, c?.contact_email ? `Questions: ${c.contact_email}` : ""].filter(Boolean),
      });
      emailed = await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null, idempotencyKey: `purchase-order-${x.id}` })
        .then(() => true)
        .catch((e) => { console.error("[purchase] order email failed", e?.message || e); return false; });
    }
    res.json({ ok: true, poNumber: order.po, emailed, sentTo: to || null });
  });

  route("post", "/admin/purchase/requests/:id/cancel", async (req, res) => {
    const x = await loadRequest(db, req, req.params.id);
    if (!["QUOTING", "AWAITING_APPROVAL", "APPROVED"].includes(x.status)) throw fail(409, "This one can no longer be cancelled here.");
    if (x.requested_by !== req.user.id && !OFFICE_ROLES.has(role(req))) throw fail(403, "Only the person who asked or the church office can cancel it.");
    await db.tx(async (t) => {
      await t.none("update church_purchase_requests set status='CANCELLED', updated_at=now() where id=$1", [x.id]);
      await log(t, req, "CANCELLED", { requestId: x.id, detail: { reason: clean(req.body?.reason, 500) || null } });
    });
    res.json({ ok: true });
  });

  route("get", "/admin/purchase/requests/:id/events", async (req, res) => {
    const x = await loadRequest(db, req, req.params.id);
    const events = await db.any(
      `select e.action, e.detail, e.created_at as "createdAt", p.full_name as "memberName" from church_purchase_events e left join members p on p.id=e.member_pk where e.request_id=$1 order by e.created_at`,
      [x.id]
    );
    res.json({ events });
  }, { write: false });

  return r;
}
