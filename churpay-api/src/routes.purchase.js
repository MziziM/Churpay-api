// Purchase, step 1 (founder 2026-10-27): ask to buy, quotes, approval by amount, the order sent to the supplier.
// Money › Purchase in the portal (public/admin/beta-purchase.js). Rules in src/purchase-rules.js.
// Included on Church+; a Growth church needs the Purchase add-on (R199 a month), which the owner switches on.
import express from "express";
import crypto from "node:crypto";
import { resolveChurchPlatformFeeConfig, normalizePlatformFeeTierCode } from "./platform-fees.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { addonState, startPurchaseTrial, keepPurchase, payAddonByCard, verifyAddonCard, stopPurchase } from "./purchase-billing.js";
import { paystackApi } from "./payments/paystack-gateway.js";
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
  invoiceDiffers,
  changeSteps,
  nextChangeStep,
  orderCanChange,
  orderLabel,
  OWED_BUCKETS,
  owedBucket,
  DEFAULT_PAYMENT_TERMS_DAYS,
  budgetLeft,
  amountAfterCredits,
  monthsCovered,
  standingTotal,
  standingRoom,
  contractActBy,
  contractState,
  SUPPLIER_DOC_KINDS,
} from "./purchase-rules.js";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const clean = (v, max = 500) => String(v ?? "").trim().slice(0, max);
// A web page for an ask or a quote (an online store's product page): only http(s), at most 1 000 characters.
const cleanLink = (v) => {
  const text = String(v ?? "").trim();
  if (!text) return null;
  let url;
  try { url = new URL(/^[a-z][a-z0-9+.-]*:/i.test(text) ? text : `https://${text}`); } catch { throw fail(422, "That link does not look right. Copy it from the store's page."); }
  if (!/^https?:$/.test(url.protocol) || !url.hostname.includes(".") || url.href.length > 1000) throw fail(422, "That link does not look right. Copy it from the store's page.");
  return url.href;
};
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
/** A PDF or photo sent as base64 in the JSON body, or null when none was attached. */
function fileFrom(f, what = "the file") {
  if (!f?.data) return null;
  const buf = Buffer.from(String(f.data).replace(/^data:[^,]*,/, ""), "base64");
  if (!buf.length || buf.length > MAX_FILE_BYTES) throw fail(422, "Attach a PDF or photo under 4 MB.");
  const mime = clean(f.type, 80) || "application/octet-stream";
  if (!/^(application\/pdf|image\/(png|jpe?g|webp|heic))$/i.test(mime)) throw fail(422, `Attach ${what} as a PDF or a photo.`);
  return { name: clean(f.name, 160) || "document", mime, buf };
}

/**
 * A paid order meets its bank statement line (the Bank inbox): the same amount out, from 3 days before to 10 days after
 * the payment date. Only a pair with no rival on either side is matched, so two equal payments are never guessed.
 * The line leaves the inbox and the expense counts as cleared.
 */
export async function matchPurchaseBankLines(db, churchId) {
  const orders = await db.any(
    `select o.id, o.request_id, o.expense_id, (o.invoice_amount - o.credit_total)::numeric as amount, o.paid_on, o.po_number
       from church_purchase_orders o
      where o.church_id=$1 and o.status='PAID' and o.bank_line_id is null and o.expense_id is not null and o.paid_on > current_date - 90`,
    [churchId]
  ).catch((e) => (e?.code === "42P01" || e?.code === "42703" ? [] : Promise.reject(e)));
  let matched = 0;
  for (const o of orders) {
    const lines = await db.any(
      `select id, description from statement_inbox_rows
        where church_id=$1 and status='NEW' and expense_amount=$2 and statement_date between $3::date - 3 and $3::date + 10`,
      [churchId, o.amount, o.paid_on]
    ).catch(() => []);
    if (lines.length !== 1) continue;
    const rivals = await db.one(
      `select count(*)::int as n from church_purchase_orders
        where church_id=$1 and id<>$2 and status='PAID' and bank_line_id is null and (invoice_amount - credit_total)=$3 and paid_on between $4::date - 10 and $4::date + 3`,
      [churchId, o.id, o.amount, o.paid_on]
    );
    if (rivals.n) continue;
    await db.tx(async (t) => {
      const line = await t.oneOrNone("update statement_inbox_rows set status='POSTED', updated_at=now() where id=$1 and status='NEW' returning id", [lines[0].id]);
      if (!line) return;
      await t.none("update church_purchase_orders set bank_line_id=$2, bank_matched_at=now() where id=$1", [o.id, line.id]);
      await t.none("update church_expenses set reconciliation_status='CLEARED', cleared_at=now(), updated_at=now() where id=$1 and church_id=$2", [o.expense_id, churchId]);
      await t.none(
        "insert into church_purchase_events (church_id, request_id, action, detail) values ($1,$2,'BANK_MATCHED',$3::jsonb)",
        [churchId, o.request_id, JSON.stringify({ po: o.po_number, line: lines[0].description || null })]
      );
      matched += 1;
    });
  }
  return matched;
}

/**
 * INCLUDED (Church+), TRIAL (Growth, the free month), ADDON (Growth, kept and paid or within its grace),
 * ADDON_AVAILABLE (Growth, free month not used), TRIAL_ENDED, LAPSED (the add-on invoice went unpaid), UPGRADE (Starter).
 */
export async function purchaseAccess(db, churchId) {
  const fee = await resolveChurchPlatformFeeConfig(db, churchId).catch(() => null);
  const tier = normalizePlatformFeeTierCode(fee?.tierCode);
  if (tier === "CHURCH_PLUS" || tier === "ENTERPRISE") return { state: "INCLUDED", tier };
  if (tier !== "GROWTH") return { state: "UPGRADE", tier };
  const addon = await db.oneOrNone("select * from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  const invoice = await db.oneOrNone(
    `select invoice_number as "invoiceNumber", amount_cents::int as "amountCents", due_at as "dueAt", plan_code as "planCode"
       from church_subscription_invoices where church_id=$1 and kind='ADDON' and status='ISSUED' order by issued_at desc limit 1`,
    [churchId]
  ).catch(() => null);
  const brand = String(addon?.card_brand || "card");
  const card = addon?.card_last4 ? { brand: brand.charAt(0).toUpperCase() + brand.slice(1), last4: addon.card_last4, exp: addon.card_exp || null } : null;
  return { ...addonState(addon), tier, openInvoice: invoice || null, card };
}
const canUse = (access) => access.state === "INCLUDED" || access.state === "ADDON" || access.state === "TRIAL";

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
        if (!canUse(access)) throw fail(403, access.state === "UPGRADE" ? "Purchase is on Church+, or Growth with the Purchase add-on." : access.state === "LAPSED" ? "The Purchase invoice is not paid. Pay it to carry on." : access.state === "STOPPED" ? "Your church stopped Purchase. Keep it again under Money › Purchase to carry on." : access.state === "TRIAL_ENDED" ? "Your free month of Purchase ended. Keep it under Money › Purchase to carry on." : "Purchase is an add-on on Growth. Start the free month, or keep it, under Money › Purchase.", "PURCHASE_NOT_ON");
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
    return formatRef(kind === "ORDER" ? "PO" : kind === "STANDING" ? "SO" : "PR", year, row.last_value);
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
    const [settings, suppliers, requests, quotes, approvals, orders, ministries, links, categories, pastors] = await Promise.all([
      loadSettings(churchId),
      db.any(
        `select id, name, cipc_number as "cipcNumber", contact_name as "contactName", phone, email, category, notes,
                bank_name as "bankName", right(coalesce(bank_account_number,''), 4) as "bankLast4", bank_branch_code as "bankBranchCode",
                bank_account_holder as "bankAccountHolder", bank_confirmed_at as "bankConfirmedAt", bank_entered_by as "bankEnteredBy",
                payment_terms_days as "paymentTermsDays", vat_number as "vatNumber", address, details_from_supplier_at as "detailsFromSupplierAt",
                (select coalesce(json_agg(json_build_object('id', d.id, 'kind', d.kind, 'filename', d.filename, 'expiresOn', d.expires_on, 'fromSupplier', d.from_supplier, 'createdAt', d.created_at) order by d.created_at desc), '[]'::json)
                   from church_supplier_documents d where d.supplier_id = church_suppliers.id) as documents,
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
                r.rejected_reason as "rejectedReason", r.created_at as "createdAt", r.standing_order_id as "standingOrderId", r.link_url as "linkUrl"
           from church_purchase_requests r
           left join church_ministries m on m.id = r.ministry_id
           left join members p on p.id = r.requested_by
          where r.church_id=$1 and (r.status not in ('REJECTED','CANCELLED','PAID') or r.updated_at > now() - interval '120 days')
          order by r.created_at desc limit 300`,
        [churchId]
      ),
      db.any(
        `select q.id, q.request_id as "requestId", q.supplier_id as "supplierId", s.name as "supplierName", q.amount::float as amount,
                q.delivery_days as "deliveryDays", q.note, q.filename, q.from_supplier as "fromSupplier", q.created_at as "createdAt", q.link_url as "linkUrl"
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
        `select o.request_id as "requestId", o.po_number as "poNumber", o.amount::float as amount, o.status, o.sent_to as "sentTo", o.sent_at as "sentAt", s.name as "supplierName",
                o.supplier_id as "supplierId", o.received_at as "receivedAt", o.received_all as "receivedAll", o.received_note as "receivedNote", rb.full_name as "receivedByName",
                o.delivery_filename as "deliveryFilename", o.asset_id as "assetId",
                o.invoice_number as "invoiceNumber", o.invoice_date as "invoiceDate", o.invoice_amount::float as "invoiceAmount", o.invoice_vat::float as "invoiceVat",
                o.revision, o.invoice_due_date::text as "invoiceDueDate", o.credit_total::float as "creditTotal",
                (select coalesce(json_agg(json_build_object('id', c.id, 'number', c.number, 'date', c.credit_date, 'amount', c.amount, 'reason', c.reason, 'afterPayment', c.after_payment, 'file', c.filename is not null) order by c.created_at), '[]'::json)
                   from church_purchase_credit_notes c where c.order_id = o.id) as "creditNotes",
                o.invoice_filename as "invoiceFilename", o.invoice_by as "invoiceBy", o.invoice_at as "invoiceAt", o.invoice_differs as "invoiceDiffers",
                o.difference_accepted_by as "differenceAcceptedBy", o.difference_reason as "differenceReason",
                o.paid_at as "paidAt", o.paid_on as "paidOn", o.paid_reference as "paidReference", o.pop_filename as "popFilename", pb.full_name as "paidByName",
                o.expense_id as "expenseId", o.bank_matched_at as "bankMatchedAt",
                (s.bank_confirmed_at is not null and s.pending_bank is null) as "bankReady",
                (s.bank_confirmed_at > o.sent_at) as "bankChangedSinceOrder",
                case when $2 then json_build_object('bankName', s.bank_name, 'accountNumber', s.bank_account_number, 'branchCode', s.bank_branch_code, 'accountHolder', s.bank_account_holder) end as "payTo"
           from church_purchase_orders o join church_suppliers s on s.id = o.supplier_id
           left join members rb on rb.id = o.received_by left join members pb on pb.id = o.paid_by
          where o.church_id=$1`,
        [churchId, OFFICE_ROLES.has(role(req))]
      ),
      db.any("select id, name from church_ministries where church_id=$1 and active order by lower(name)", [churchId]).catch(() => []),
      db.any(
        `select l.request_id as "requestId", l.supplier_id as "supplierId", s.name as "supplierName", l.kind, l.token, l.used_at as "usedAt", l.created_at as "createdAt"
           from church_purchase_links l join church_suppliers s on s.id=l.supplier_id where l.church_id=$1 and l.expires_at > now()`,
        [churchId]
      ).catch(() => []),
      db.any(
        `select category, budget_amount::float as budget from church_expense_budgets
          where church_id=$1 and period_month = date_trunc('month', current_date)::date order by lower(category)`,
        [churchId]
      ).catch(() => []),
      db.oneOrNone("select count(*)::int as n from members where church_id=$1 and lower(role)='pastor'", [churchId]),
    ]);
    // changes to sent orders (step 3) and who said yes to each
    const [changes, changeApprovals] = await Promise.all([
      db.any(
        `select c.id, c.request_id as "requestId", c.revision, c.old_amount::float as "oldAmount", c.new_amount::float as "newAmount", c.what, c.reason, c.status,
                c.requested_by as "requestedBy", p.full_name as "requestedByName", c.rejected_reason as "rejectedReason", c.decided_at as "decidedAt",
                c.sent_to as "sentTo", c.created_at as "createdAt"
           from church_purchase_order_changes c left join members p on p.id = c.requested_by where c.church_id=$1 order by c.created_at`,
        [churchId]
      ).catch(() => []),
      db.any(
        `select a.change_id as "changeId", a.step, a.decision, p.full_name as "memberName", a.note, a.created_at as "createdAt"
           from church_purchase_change_approvals a left join members p on p.id = a.member_pk where a.church_id=$1 order by a.created_at`,
        [churchId]
      ).catch(() => []),
    ]);
    // this month's spend and what open orders hold, per budget category
    const spent = await db.any(
      `select lower(category) as k, sum(amount)::float as total from church_expenses
        where church_id=$1 and coalesce(status,'ACTIVE') <> 'VOIDED' and date_trunc('month', expense_date) = date_trunc('month', current_date)
        group by 1`,
      [churchId]
    ).catch(() => []);
    const held = await db.any(
      "select lower(category) as k, sum(amount)::float as total from church_purchase_orders where church_id=$1 and status in ('SENT','RECEIVED','INVOICED') group by 1",
      [churchId]
    );
    const byKey = (rows) => Object.fromEntries(rows.map((x) => [x.k, x.total]));
    const spentBy = byKey(spent), heldBy = byKey(held);
    const budgets = categories.map((b) => ({ category: b.category, budget: b.budget, spent: spentBy[String(b.category).toLowerCase()] || 0, held: heldBy[String(b.category).toLowerCase()] || 0 }));
    const group = (rows) => rows.reduce((m, x) => ((m[x.requestId] = m[x.requestId] || []).push(x), m), {});
    const qBy = group(quotes), aBy = group(approvals), lBy = group(links), oBy = Object.fromEntries(orders.map((o) => [o.requestId, o]));
    const cBy = group(changes);
    const caBy = changeApprovals.reduce((m, a) => ((m[a.changeId] = m[a.changeId] || []).push(a), m), {});
    const churchHasPastor = (pastors?.n || 0) > 0;
    const others = await db.oneOrNone(`select count(*)::int as n from members where church_id=$1 and id <> $2 and lower(role) in ('admin','finance','accountant','pastor') and deleted_at is null`, [churchId, req.user.id]).catch(() => null);
    // a ministry leader sees only what they asked for; the office and the pastor see the church's purchases
    const seesAll = OFFICE_ROLES.has(role(req)) || role(req) === "pastor" || role(req) === "super";
    const out = requests.filter((x) => seesAll || x.requestedBy === req.user.id).map((x) => {
      const amount = x.chosenQuoteId ? (qBy[x.id] || []).find((q) => q.id === x.chosenQuoteId)?.amount || x.estimate : x.estimate;
      const approved = (aBy[x.id] || []).filter((a) => a.decision === "APPROVED").map((a) => a.step);
      const waiting = x.status === "AWAITING_APPROVAL" ? nextStep(amount, approved, settings) : null;
      const orderChanges = (cBy[x.id] || []).map((c) => {
        const said = caBy[c.id] || [];
        const next = c.status === "PENDING" ? nextChangeStep(c.oldAmount, c.newAmount, said.filter((a) => a.decision === "APPROVED").map((a) => a.step), settings) : null;
        return { ...c, approvals: said, steps: changeSteps(c.oldAmount, c.newAmount, settings), waitingFor: next, waitingRoles: next ? rolesForStep(next, { churchHasPastor }) : [] };
      });
      const pendingChange = orderChanges.find((c) => c.status === "PENDING") || null;
      return {
        ...x,
        amount,
        quotes: qBy[x.id] || [],
        approvals: aBy[x.id] || [],
        order: oBy[x.id] ? { ...oBy[x.id], label: orderLabel(oBy[x.id].poNumber, oBy[x.id].revision), canChange: orderCanChange(oBy[x.id]) } : null,
        changes: orderChanges,
        pendingChange,
        links: (lBy[x.id] || []).map((l) => ({ supplierId: l.supplierId, supplierName: l.supplierName, kind: l.kind, url: `${PUBLIC_BASE()}/o/s/${l.token}`, usedAt: l.usedAt })),
        quotesNeeded: quotesNeeded(amount, settings),
        steps: approvalSteps(amount, settings),
        waitingFor: waiting,
        waitingRoles: waiting ? rolesForStep(waiting, { churchHasPastor }) : [],
      };
    });
    // standing orders and contracts (step 4)
    const [standingRows, standingApprovals, contractRows] = seesAll ? await Promise.all([
      db.any(
        `select so.id, so.ref, so.supplier_id as "supplierId", s.name as "supplierName", so.title, so.details, so.category, so.ministry_id as "ministryId",
                so.monthly_limit::float as "monthlyLimit", so.starts_on::text as "startsOn", so.ends_on::text as "endsOn", so.total_limit::float as "totalLimit",
                so.status, so.requested_by as "requestedBy", p.full_name as "requestedByName", so.approved_at as "approvedAt", so.rejected_reason as "rejectedReason",
                so.ended_at as "endedAt", so.end_reason as "endReason", so.contract_id as "contractId", so.created_at as "createdAt",
                coalesce((select sum(coalesce(o.amount, rq.estimate)) from church_purchase_requests rq left join church_purchase_orders o on o.request_id = rq.id
                           where rq.standing_order_id = so.id and rq.status not in ('REJECTED','CANCELLED')
                             and date_trunc('month', rq.created_at) = date_trunc('month', now())), 0)::float as "usedThisMonth",
                coalesce((select sum(coalesce(o.amount, rq.estimate)) from church_purchase_requests rq left join church_purchase_orders o on o.request_id = rq.id
                           where rq.standing_order_id = so.id and rq.status not in ('REJECTED','CANCELLED')), 0)::float as "usedTotal"
           from church_purchase_standing_orders so join church_suppliers s on s.id = so.supplier_id left join members p on p.id = so.requested_by
          where so.church_id=$1 and (so.status in ('AWAITING_APPROVAL','ACTIVE') or so.created_at > now() - interval '365 days')
          order by so.created_at desc`,
        [churchId]
      ).catch(() => []),
      db.any(
        `select a.standing_id as "standingId", a.step, a.decision, p.full_name as "memberName", a.note, a.created_at as "createdAt"
           from church_purchase_standing_approvals a left join members p on p.id = a.member_pk where a.church_id=$1 order by a.created_at`,
        [churchId]
      ).catch(() => []),
      db.any(
        `select c.id, c.supplier_id as "supplierId", s.name as "supplierName", c.title, c.counterparty, c.kind, c.starts_on::text as "startsOn", c.ends_on::text as "endsOn",
                c.notice_days as "noticeDays", c.auto_renews as "autoRenews", c.amount::float as amount, c.amount_period as "amountPeriod", c.notes, c.filename,
                c.status, c.ended_at as "endedAt", c.created_at as "createdAt"
           from church_contracts c left join church_suppliers s on s.id = c.supplier_id
          where c.church_id=$1 order by c.status, c.ends_on nulls last, lower(c.title)`,
        [churchId]
      ).catch(() => []),
    ]) : [[], [], []];
    const saBy = standingApprovals.reduce((m, a) => ((m[a.standingId] = m[a.standingId] || []).push(a), m), {});
    const standing = standingRows.map((so) => {
      const said = saBy[so.id] || [];
      const next = so.status === "AWAITING_APPROVAL" ? nextStep(so.totalLimit, said.filter((a) => a.decision === "APPROVED").map((a) => a.step), settings) : null;
      return { ...so, approvals: said, steps: approvalSteps(so.totalLimit, settings), waitingFor: next, waitingRoles: next ? rolesForStep(next, { churchHasPastor }) : [], roomThisMonth: standingRoom(so.monthlyLimit, so.usedThisMonth) };
    });
    const today = new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10);
    const contracts = contractRows.map((c) => ({ ...c, actBy: contractActBy(c.endsOn, c.noticeDays), state: contractState(c, today) }));
    res.json({ ...base, settings, suppliers: seesAll ? suppliers : [], requests: out, ministries, budgets: seesAll ? budgets : [], churchHasPastor, soleApprover: (others?.n ?? 1) === 0, stepLabels: STEP_LABELS, standing, contracts, docKinds: SUPPLIER_DOC_KINDS });
  }, { write: false });

  // Growth: the church starts its free month, then keeps Purchase on a Churpay invoice (src/purchase-billing.js)
  route("post", "/admin/purchase/trial", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Ask the church office or the pastor to start the free month.");
    const access = await purchaseAccess(db, church(req));
    if (access.state === "UPGRADE") throw fail(409, "Purchase needs Growth or Church+ first.");
    if (access.state !== "ADDON_AVAILABLE" && access.state !== "ADDON_REQUESTED") throw fail(409, access.state === "INCLUDED" || access.state === "ADDON" ? "Purchase is already on." : "Your church has already had its free month of Purchase.", "TRIAL_USED");
    const out = await startPurchaseTrial(church(req), req.user.id);
    await log(db, req, "TRIAL_STARTED", { detail: { endsAt: out.trialEndsAt } });
    res.json({ ok: true, state: "TRIAL", trialEndsAt: out.trialEndsAt });
  }, { write: false });
  route("post", "/admin/purchase/keep", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin keeps Purchase for the church.");
    const access = await purchaseAccess(db, church(req));
    if (access.state === "UPGRADE") throw fail(409, "Purchase needs Growth or Church+ first.");
    if (access.state === "INCLUDED") throw fail(409, "Purchase is included on Church+.");
    if (access.ownerGranted) throw fail(409, "Churpay has switched Purchase on for your church.");
    const out = await keepPurchase(church(req), { billing: req.body?.billing === "ANNUAL" ? "ANNUAL" : "MONTHLY", memberId: req.user.id });
    await log(db, req, "KEPT", { detail: { invoice: out.invoice.invoiceNumber, billing: req.body?.billing === "ANNUAL" ? "ANNUAL" : "MONTHLY" } });
    res.json({ ok: true, invoice: { number: out.invoice.invoiceNumber, amountCents: out.invoice.amountCents, dueAt: out.invoice.dueAt }, reused: out.reused });
  }, { write: false });

  // by card: a Paystack checkout to Churpay's own account for the open add-on invoice (made now if keeping)
  route("post", "/admin/purchase/pay-card", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin pays for Purchase.");
    const access = await purchaseAccess(db, church(req));
    if (access.state === "UPGRADE") throw fail(409, "Purchase needs Growth or Church+ first.");
    if (access.state === "INCLUDED") throw fail(409, "Purchase is included on Church+.");
    if (access.ownerGranted) throw fail(409, "Churpay has switched Purchase on for your church.");
    const me = await db.oneOrNone("select email, full_name from members where id=$1", [req.user.id]);
    const c = await db.oneOrNone("select contact_email from churches where id=$1", [church(req)]);
    const billing = req.body?.billing === "ANNUAL" ? "ANNUAL" : req.body?.billing === "MONTHLY" ? "MONTHLY" : null;
    const out = await payAddonByCard({ churchId: church(req), billing, payerEmail: me?.email || c?.contact_email, payerName: me?.full_name, actorId: req.user.id, paystack: paystackApi });
    await log(db, req, "CARD_CHECKOUT", { detail: { invoice: out.invoiceNumber, amountCents: out.amountCents } });
    res.json({ ok: true, ...out });
  }, { write: false });
  // the church stops the add-on: works to the end of the paid time, nothing more invoiced or charged (founder 2026-10-28)
  route("post", "/admin/purchase/stop", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin stops Purchase for the church.");
    const out = await stopPurchase(church(req), { memberId: req.user.id, reason: clean(req.body?.reason, 500) });
    await log(db, req, "STOPPED", { detail: { worksUntil: out.worksUntil, voided: out.voided } });
    res.json({ ok: true, ...out });
  }, { write: false });
  route("post", "/admin/purchase/pay-card/verify", async (req, res) => {
    const out = await verifyAddonCard({ churchId: church(req), reference: req.body?.reference, paystack: paystackApi });
    res.json({ ok: true, ...out });
  }, { write: false });

  route("put", "/admin/purchase/settings", async (req, res) => {
    if (!["admin", "finance", "accountant"].includes(role(req))) throw fail(403, "Only the treasurer or an admin can change the amounts.");
    const current = await loadSettings(church(req));
    const s = { quoteFrom: money(req.body?.quoteFrom), pastorFrom: money(req.body?.pastorFrom), councilFrom: money(req.body?.councilFrom) };
    if (Object.values(s).some((v) => !Number.isFinite(v) || v < 0)) throw fail(422, "Type each amount in rand, like 2000.");
    if (!(s.quoteFrom <= s.pastorFrom && s.pastorFrom <= s.councilFrom)) throw fail(422, "The amounts must go up: quotes, then pastor, then council.");
    s.tolerancePct = req.body?.tolerancePct === undefined || req.body?.tolerancePct === "" ? current.tolerancePct : money(req.body.tolerancePct);
    if (!Number.isFinite(s.tolerancePct) || s.tolerancePct < 0 || s.tolerancePct > 25) throw fail(422, "The invoice difference must be between 0% and 25%.");
    s.budgetBlock = req.body?.budgetBlock === undefined ? current.budgetBlock : req.body.budgetBlock === true || req.body.budgetBlock === "true";
    await db.tx(async (t) => {
      await t.none(
        `insert into church_purchase_settings (church_id, quote_from, pastor_from, council_from, tolerance_pct, budget_block, updated_by, updated_at) values ($1,$2,$3,$4,$5,$6,$7,now())
         on conflict (church_id) do update set quote_from=excluded.quote_from, pastor_from=excluded.pastor_from, council_from=excluded.council_from,
           tolerance_pct=excluded.tolerance_pct, budget_block=excluded.budget_block, updated_by=excluded.updated_by, updated_at=now()`,
        [church(req), s.quoteFrom, s.pastorFrom, s.councilFrom, s.tolerancePct, s.budgetBlock, req.user.id]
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
    vat: clean(b?.vatNumber, 30) || null,
    address: clean(b?.address, 300) || null,
    // days the church has to pay this supplier's invoice (empty = 30)
    terms: b?.paymentTermsDays === "" || b?.paymentTermsDays == null ? null : Math.max(0, Math.min(180, Math.round(Number(b.paymentTermsDays) || 0))),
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
        `insert into church_suppliers (church_id, name, cipc_number, contact_name, phone, email, category, notes, pending_bank, pending_bank_by, pending_bank_at, created_by, payment_terms_days, vat_number, address)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12,$13,$14,$15) returning id`,
        [church(req), f.name, f.cipc, f.contact, f.phone, f.email, f.category, f.notes, bank ? JSON.stringify(bank) : null, bank ? req.user.id : null, bank ? new Date() : null, req.user.id, f.terms, f.vat, f.address]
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
        `update church_suppliers set name=$3, cipc_number=$4, contact_name=$5, phone=$6, email=$7, category=$8, notes=$9, payment_terms_days=$10, vat_number=$11, address=$12, updated_at=now() where id=$1 and church_id=$2 and active`,
        [req.params.id, church(req), f.name, f.cipc, f.contact, f.phone, f.email, f.category, f.notes, f.terms, f.vat, f.address]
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
    const link = cleanLink(req.body?.link);
    const row = await db.tx(async (t) => {
      const ref = await nextNumber(t, church(req), "REQUEST");
      const x = await t.one(
        `insert into church_purchase_requests (church_id, ref, title, details, reason, ministry_id, category, estimate, needed_by, emergency, requested_by, link_url)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) returning id, ref`,
        [church(req), ref, title, clean(req.body?.details, 2000) || null, clean(req.body?.reason, 1000) || null, ministryId, clean(req.body?.category, 80) || null, estimate, neededBy, req.body?.emergency === true, req.user.id, link]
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
    const file = fileFrom(req.body?.file, "the quote");
    const link = cleanLink(req.body?.link);
    const dup = await db.oneOrNone("select id from church_purchase_quotes where request_id=$1 and supplier_id=$2", [x.id, supplierId]);
    if (dup) throw fail(409, "That supplier already has a quote on this ask. Remove it first to replace it.");
    const q = await db.tx(async (t) => {
      const row = await t.one(
        `insert into church_purchase_quotes (church_id, request_id, supplier_id, amount, delivery_days, note, filename, mime_type, document, added_by, link_url)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) returning id`,
        [church(req), x.id, supplierId, amount, days, clean(req.body?.note, 500) || null, file?.name || null, file?.mime || null, file?.buf || null, req.user.id, link]
      );
      await log(t, req, "QUOTE_ADDED", { requestId: x.id, supplierId, detail: { amount, file: !!file, link: !!link } });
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
    if (settings.budgetBlock && x.category) {
      // the church chose to stop asks over budget (gaps, founder 2026-11-10): this month's line, less spent and held on orders
      const line = await db.oneOrNone(
        `select budget_amount::float as budget from church_expense_budgets where church_id=$1 and lower(category)=lower($2) and period_month = date_trunc('month', current_date)::date`,
        [church(req), x.category]
      ).catch(() => null);
      if (line) {
        const spentRow = await db.one(
          `select coalesce(sum(amount),0)::float as total from church_expenses where church_id=$1 and lower(category)=lower($2) and coalesce(status,'ACTIVE') <> 'VOIDED'
              and date_trunc('month', expense_date) = date_trunc('month', current_date)`, [church(req), x.category]);
        const heldRow = await db.one(`select coalesce(sum(amount),0)::float as total from church_purchase_orders where church_id=$1 and lower(category)=lower($2) and status in ('SENT','RECEIVED','INVOICED')`, [church(req), x.category]);
        const left = budgetLeft(line.budget, spentRow.total, heldRow.total);
        if (left != null && chosen.amount > left) throw fail(409, `${x.category} has ${rand(Math.max(0, left))} left this month and this costs ${rand(chosen.amount)}. Your church stops asks over budget: raise the budget line, or the treasurer turns the stop off under Rules.`, "OVER_BUDGET");
      }
    }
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
    const invoiceUrl = await supplierLink(db, { churchId: church(req), requestId: x.id, supplierId: q.supplier_id, kind: "INVOICE", memberId: req.user.id }).catch(() => "");
    if (to) {
      const mail = buildBrandedInfoEmail({
        actionLabel: invoiceUrl ? "Send your invoice" : "",
        actionUrl: invoiceUrl,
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
        notes: [`Please put ${order.po} on your invoice and delivery note.`, invoiceUrl ? "When you invoice, send it with the button below: no account is needed." : "", c?.contact_email ? `Questions: ${c.contact_email}` : ""].filter(Boolean),
      });
      emailed = await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null, idempotencyKey: `purchase-order-${x.id}` })
        .then(() => true)
        .catch((e) => { console.error("[purchase] order email failed", e?.message || e); return false; });
    }
    res.json({ ok: true, poNumber: order.po, emailed, sentTo: to || null, invoiceUrl: invoiceUrl || null });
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

  // ---- Step 3: change a sent order, with a fresh yes ----
  // Ask for a change: the new total, what changes and why. One change waits at a time; none once the invoice is in.
  route("post", "/admin/purchase/requests/:id/change", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The church office asks for a change to an order.");
    const { x, o } = await loadOrder(db, req, req.params.id);
    if (!orderCanChange(o)) throw fail(409, o.invoice_number ? "The supplier's invoice is in. A difference now goes through the invoice check instead." : "This order can no longer change.", "CANNOT_CHANGE");
    const newAmount = money(req.body?.newAmount);
    const what = clean(req.body?.what, 1000);
    const reason = clean(req.body?.reason, 1000);
    if (!(newAmount > 0)) throw fail(422, "Give the new total for the order, in rand.");
    if (!what) throw fail(422, "Say what changes, for example 2 more microphones.");
    if (!reason) throw fail(422, "Say why the order changes.");
    const settings = await loadSettings(church(req));
    const change = await db.tx(async (t) => {
      const waiting = await t.oneOrNone("select id from church_purchase_order_changes where order_id=$1 and status='PENDING'", [o.id]);
      if (waiting) throw fail(409, "A change to this order is already waiting for approval.");
      const c = await t.one(
        `insert into church_purchase_order_changes (church_id, request_id, order_id, revision, old_amount, new_amount, what, reason, requested_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9) returning id`,
        [church(req), x.id, o.id, Number(o.revision || 0) + 1, o.amount, newAmount, what, reason, req.user.id]
      );
      await log(t, req, "CHANGE_ASKED", { requestId: x.id, detail: { po: o.po_number, from: Number(o.amount), to: newAmount, what } });
      return c;
    });
    res.status(201).json({ ok: true, id: change.id, steps: changeSteps(o.amount, newAmount, settings) });
  });

  const loadChange = async (t, req, id) => {
    if (!UUID.test(String(id))) throw fail(404, "That change was not found.");
    const c = await t.oneOrNone("select * from church_purchase_order_changes where id=$1 and church_id=$2", [id, church(req)]);
    if (!c) throw fail(404, "That change was not found.");
    return c;
  };

  route("post", "/admin/purchase/changes/:id/decide", async (req, res) => {
    const c = await loadChange(db, req, req.params.id);
    if (c.status !== "PENDING") throw fail(409, "This change is not waiting for approval.");
    const decision = req.body?.decision === "REJECT" ? "REJECTED" : req.body?.decision === "APPROVE" ? "APPROVED" : null;
    if (!decision) throw fail(422, "Approve or decline.");
    const settings = await loadSettings(church(req));
    const approved = (await db.any("select step from church_purchase_change_approvals where change_id=$1 and decision='APPROVED'", [c.id])).map((a) => a.step);
    const step = nextChangeStep(c.old_amount, c.new_amount, approved, settings);
    if (!step) throw fail(409, "Every step is already approved.");
    const pastors = await db.one("select count(*)::int as n from members where church_id=$1 and lower(role)='pastor'", [church(req)]);
    const roles = rolesForStep(step, { churchHasPastor: pastors.n > 0 });
    if (!roles.includes(role(req))) throw fail(403, `This step is for the ${STEP_LABELS[step].toLowerCase()}.`, "NOT_YOUR_STEP");
    const note = clean(req.body?.note, 1000) || null;
    if (decision === "APPROVED") {
      if (req.body?.notRelated !== true) throw fail(422, "Confirm you are not related to the supplier and gain nothing from this.", "DECLARE");
      const already = await db.oneOrNone("select 1 from church_purchase_change_approvals where change_id=$1 and member_pk=$2 and decision='APPROVED'", [c.id, req.user.id]);
      if ((c.requested_by === req.user.id || already) && (await othersWithRoles(roles, church(req), req.user.id)) > 0) {
        throw fail(403, c.requested_by === req.user.id ? "You asked for this change, so someone else must approve it." : "You already approved a step. Someone else gives this one.", "SECOND_PERSON");
      }
      if (step === "COUNCIL" && !clean(req.body?.councilMinute, 500)) throw fail(422, "Give the meeting and minute where the council or committee said yes.");
    } else if (!note) throw fail(422, "Say why, so the office knows.");
    const result = await db.tx(async (t) => {
      await t.none(
        "insert into church_purchase_change_approvals (church_id, change_id, step, decision, member_pk, not_related, note) values ($1,$2,$3,$4,$5,$6,$7)",
        [church(req), c.id, step, decision, req.user.id, req.body?.notRelated === true, note]
      );
      if (step === "COUNCIL" && decision === "APPROVED") await t.none("update church_purchase_order_changes set council_minute=$2 where id=$1", [c.id, clean(req.body.councilMinute, 500)]);
      const finished = decision === "APPROVED" && !nextChangeStep(c.old_amount, c.new_amount, [...approved, step], settings);
      if (decision === "REJECTED") {
        await t.none("update church_purchase_order_changes set status='REJECTED', rejected_reason=$2, decided_at=now() where id=$1", [c.id, note]);
      } else if (finished) {
        const o = await t.one("select * from church_purchase_orders where id=$1 for update", [c.order_id]);
        if (!orderCanChange(o)) throw fail(409, "The supplier's invoice came in meanwhile, so the order can no longer change.", "CANNOT_CHANGE");
        await t.none("update church_purchase_orders set amount=$2, revision=$3 where id=$1", [o.id, c.new_amount, c.revision]);
        await t.none("update church_purchase_order_changes set status='APPROVED', decided_at=now() where id=$1", [c.id]);
      }
      await log(t, req, decision === "APPROVED" ? (finished ? "CHANGE_APPROVED" : "CHANGE_STEP_APPROVED") : "CHANGE_DECLINED", { requestId: c.request_id, detail: { step, from: Number(c.old_amount), to: Number(c.new_amount), revision: c.revision } });
      return finished;
    });
    let emailed = false;
    if (result) emailed = await sendRevisedOrder(req, c).catch((e) => { console.error("[purchase] revised order email failed", e?.message || e); return false; });
    res.json({ ok: true, step, approved: result, emailed, status: decision === "REJECTED" ? "REJECTED" : result ? "APPROVED" : "PENDING" });
  });

  route("post", "/admin/purchase/changes/:id/cancel", async (req, res) => {
    const c = await loadChange(db, req, req.params.id);
    if (c.status !== "PENDING") throw fail(409, "This change is not waiting any more.");
    if (c.requested_by !== req.user.id && !OFFICE_ROLES.has(role(req))) throw fail(403, "Only the person who asked or the church office can cancel it.");
    await db.tx(async (t) => {
      await t.none("update church_purchase_order_changes set status='CANCELLED', decided_at=now() where id=$1", [c.id]);
      await log(t, req, "CHANGE_CANCELLED", { requestId: c.request_id, detail: { revision: c.revision } });
    });
    res.json({ ok: true });
  });

  // The supplier gets the revised order: the new total, what changed, and the same invoice link.
  const sendRevisedOrder = async (req, c) => {
    const o = await db.one("select o.*, s.name, s.email, s.contact_name from church_purchase_orders o join church_suppliers s on s.id=o.supplier_id where o.id=$1", [c.order_id]);
    const to = o.sent_to || o.email;
    if (!to) return false;
    const x = await db.one("select title from church_purchase_requests where id=$1", [c.request_id]);
    const ch = await db.oneOrNone("select name, contact_email from churches where id=$1", [church(req)]);
    const label = orderLabel(o.po_number, c.revision);
    const invoiceUrl = await supplierLink(db, { churchId: church(req), requestId: c.request_id, supplierId: o.supplier_id, kind: "INVOICE", memberId: req.user.id }).catch(() => "");
    const mail = buildBrandedInfoEmail({
      actionLabel: invoiceUrl ? "Send your invoice" : "",
      actionUrl: invoiceUrl,
      subject: `Revised purchase order ${label} from ${ch?.name || "a church"}`,
      recipientName: o.contact_name || o.name,
      headline: `Order ${label}`,
      intro: `${ch?.name || "The church"} has changed order ${o.po_number}. This revision replaces the one before.`,
      statusPill: "Revised order",
      details: [
        ["Order number", label],
        ["What", x.title],
        ["What changed", c.what],
        ["Was", randCents(c.old_amount)],
        ["Now", randCents(c.new_amount)],
        ["Church", ch?.name || ""],
      ],
      notes: [`Please put ${o.po_number} on your invoice and invoice the new total.`, ch?.contact_email ? `Questions: ${ch.contact_email}` : ""].filter(Boolean),
    });
    await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, replyTo: ch?.contact_email || null, fromName: ch?.name || null, idempotencyKey: `purchase-order-change-${c.id}` });
    await db.none("update church_purchase_order_changes set sent_to=$2, sent_at=now() where id=$1", [c.id, to]);
    return true;
  };

  // ---- Step 3: what the church owes its suppliers, by due date ----
  route("get", "/admin/purchase/owed", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The church office and the pastor see what is owed.");
    const rows = await db.any(
      `select o.request_id as "requestId", r.ref, r.title, o.po_number as "poNumber", o.revision, s.id as "supplierId", s.name as "supplierName",
              o.invoice_number as "invoiceNumber", coalesce(o.invoice_date, o.invoice_at::date)::text as "invoiceDate",
              (o.invoice_amount - o.credit_total)::float as amount, o.credit_total::float as "creditTotal", o.received_all as "receivedAll", o.invoice_differs as "invoiceDiffers",
              o.difference_accepted_by is not null as "differenceAccepted", (s.bank_confirmed_at is not null and s.pending_bank is null) as "bankReady",
              coalesce(o.invoice_due_date, coalesce(o.invoice_date, o.invoice_at::date) + coalesce(s.payment_terms_days, $2))::text as "dueDate",
              (current_date - coalesce(o.invoice_due_date, coalesce(o.invoice_date, o.invoice_at::date) + coalesce(s.payment_terms_days, $2)))::int as "daysLate"
         from church_purchase_orders o
         join church_purchase_requests r on r.id = o.request_id
         join church_suppliers s on s.id = o.supplier_id
        where o.church_id=$1 and o.invoice_number is not null and o.status not in ('PAID','CANCELLED')
        order by "dueDate", s.name`,
      [church(req), DEFAULT_PAYMENT_TERMS_DAYS]
    );
    const items = rows.map((row) => {
      const blockers = [];
      if (!row.receivedAll) blockers.push("Not all here yet");
      if (row.invoiceDiffers && !row.differenceAccepted) blockers.push("Invoice differs from the order");
      if (!row.bankReady) blockers.push("Bank account not confirmed");
      return { ...row, label: orderLabel(row.poNumber, row.revision), bucket: owedBucket(row.daysLate), readyToPay: blockers.length === 0, blockers };
    });
    const buckets = OWED_BUCKETS.map((b) => {
      const inBucket = items.filter((i) => i.bucket === b.key);
      return { ...b, count: inBucket.length, total: Math.round(inBucket.reduce((sum, i) => sum + Number(i.amount || 0), 0) * 100) / 100 };
    });
    const total = Math.round(items.reduce((sum, i) => sum + Number(i.amount || 0), 0) * 100) / 100;
    const bySupplier = Object.values(items.reduce((m, i) => {
      const k = i.supplierId;
      m[k] = m[k] || { supplierId: k, supplierName: i.supplierName, count: 0, total: 0, oldestDaysLate: -Infinity };
      m[k].count += 1; m[k].total = Math.round((m[k].total + Number(i.amount || 0)) * 100) / 100; m[k].oldestDaysLate = Math.max(m[k].oldestDaysLate, i.daysLate);
      return m;
    }, {})).sort((a, b) => b.total - a.total);
    res.json({ total, items, buckets, bySupplier, defaultTermsDays: DEFAULT_PAYMENT_TERMS_DAYS });
  }, { write: false });

  // ---- Step 4: suppliers fill in their own details; supplier documents ----
  const loadSupplier = async (t, req, id) => {
    if (!UUID.test(String(id))) throw fail(404, "Supplier not found.");
    const sup = await t.oneOrNone("select * from church_suppliers where id=$1 and church_id=$2 and active", [id, church(req)]);
    if (!sup) throw fail(404, "Supplier not found.");
    return sup;
  };
  route("post", "/admin/purchase/suppliers/:id/details-link", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office can send this link.");
    const sup = await loadSupplier(db, req, req.params.id);
    const token = crypto.randomBytes(18).toString("base64url");
    await db.tx(async (t) => {
      await t.none(
        "insert into church_supplier_detail_links (token, church_id, supplier_id, created_by, expires_at) values ($1,$2,$3,$4, now() + interval '30 days')",
        [token, church(req), sup.id, req.user.id]
      );
      await log(t, req, "SUPPLIER_DETAILS_LINK", { supplierId: sup.id, detail: { email: req.body?.email === true && !!sup.email } });
    });
    const url = `${PUBLIC_BASE()}/o/s/${token}`;
    let emailed = false;
    if (req.body?.email === true && sup.email) {
      const c = await db.oneOrNone("select name, contact_email from churches where id=$1", [church(req)]);
      const mail = buildBrandedInfoEmail({
        actionLabel: "Fill in your details",
        actionUrl: url,
        subject: `${c?.name || "A church"} asks for your supplier details`,
        recipientName: sup.contact_name || sup.name,
        headline: "Your details for the church",
        intro: `${c?.name || "The church"} buys from ${sup.name}. Please fill in your contact details, VAT number and bank account, and attach your bank letter.`,
        statusPill: "Supplier details",
        details: [["Church", c?.name || ""], ["Supplier", sup.name], ["Link works for", "30 days"]],
        notes: ["No account is needed.", "A bank account you give is used only after someone at the church checks it against your bank letter.", c?.contact_email ? `Questions: ${c.contact_email}` : ""].filter(Boolean),
      });
      emailed = await sendEmail({ to: sup.email, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null, idempotencyKey: `supplier-details-${token}` })
        .then(() => true).catch((e) => { console.error("[purchase] supplier details email failed", e?.message || e); return false; });
    }
    res.status(201).json({ ok: true, url, emailed, supplierName: sup.name });
  });
  route("post", "/admin/purchase/suppliers/:id/documents", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office can add supplier documents.");
    const sup = await loadSupplier(db, req, req.params.id);
    const kind = String(req.body?.kind || "").toUpperCase();
    if (!SUPPLIER_DOC_KINDS[kind]) throw fail(422, "Choose what the document is.");
    const file = fileFrom(req.body?.file, "the document");
    if (!file) throw fail(422, "Attach the document as a PDF or a photo.");
    const expires = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.expiresOn || "")) ? req.body.expiresOn : null;
    await db.tx(async (t) => {
      await t.none(
        "insert into church_supplier_documents (church_id, supplier_id, kind, filename, mime_type, document, expires_on, uploaded_by) values ($1,$2,$3,$4,$5,$6,$7,$8)",
        [church(req), sup.id, kind, file.name, file.mime, file.buf, expires, req.user.id]
      );
      await log(t, req, "SUPPLIER_DOCUMENT", { supplierId: sup.id, detail: { kind, expires } });
    });
    res.status(201).json({ ok: true });
  });
  route("get", "/admin/purchase/suppliers/:id/documents/:docId", async (req, res) => {
    if (!UUID.test(String(req.params.docId))) throw fail(404, "Document not found.");
    const d = await db.oneOrNone("select filename, mime_type, document from church_supplier_documents where id=$1 and supplier_id=$2 and church_id=$3", [req.params.docId, req.params.id, church(req)]);
    if (!d) throw fail(404, "Document not found.");
    res.setHeader("Content-Type", d.mime_type);
    res.setHeader("Content-Disposition", `inline; filename="${String(d.filename).replace(/"/g, "")}"`);
    res.setHeader("Cache-Control", "no-store");
    res.send(d.document);
  }, { write: false });
  route("delete", "/admin/purchase/suppliers/:id/documents/:docId", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "Only the church office can remove supplier documents.");
    if (!UUID.test(String(req.params.docId))) throw fail(404, "Document not found.");
    const n = await db.tx(async (t) => {
      const r2 = await t.result("delete from church_supplier_documents where id=$1 and supplier_id=$2 and church_id=$3", [req.params.docId, req.params.id, church(req)]);
      if (r2.rowCount) await log(t, req, "SUPPLIER_DOCUMENT_REMOVED", { supplierId: req.params.id, detail: {} });
      return r2.rowCount;
    });
    if (!n) throw fail(404, "Document not found.");
    res.json({ ok: true });
  });

  // ---- Step 4: standing orders for regular services ----
  const loadStanding = async (t, req, id) => {
    if (!UUID.test(String(id))) throw fail(404, "That standing order was not found.");
    const so = await t.oneOrNone("select * from church_purchase_standing_orders where id=$1 and church_id=$2", [id, church(req)]);
    if (!so) throw fail(404, "That standing order was not found.");
    return so;
  };
  route("post", "/admin/purchase/standing", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The church office sets up a standing order.");
    const sup = await loadSupplier(db, req, req.body?.supplierId);
    const title = clean(req.body?.title, 160);
    const monthly = money(req.body?.monthlyLimit);
    const startsOn = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.startsOn || "")) ? req.body.startsOn : null;
    const endsOn = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.endsOn || "")) ? req.body.endsOn : null;
    if (!title) throw fail(422, "Say what it is for, for example cleaning the church every week.");
    if (!(monthly > 0)) throw fail(422, "Give the most it may cost in a month, in rand.");
    if (!startsOn || !endsOn || endsOn < startsOn) throw fail(422, "Give the first and last day; the last day must be after the first.");
    if (monthsCovered(startsOn, endsOn) > 36) throw fail(422, "A standing order can run for up to three years. Approve it again after that.");
    let contractId = null;
    if (req.body?.contractId) {
      const c = await db.oneOrNone("select id from church_contracts where id=$1 and church_id=$2", [req.body.contractId, church(req)]);
      if (!c) throw fail(422, "That contract was not found.");
      contractId = c.id;
    }
    const settings = await loadSettings(church(req));
    const total = standingTotal(monthly, startsOn, endsOn);
    const row = await db.tx(async (t) => {
      const ref = await nextNumber(t, church(req), "STANDING");
      const so = await t.one(
        `insert into church_purchase_standing_orders (church_id, ref, supplier_id, title, details, category, ministry_id, monthly_limit, starts_on, ends_on, total_limit, requested_by, contract_id)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) returning id, ref`,
        [church(req), ref, sup.id, title, clean(req.body?.details, 2000) || null, clean(req.body?.category, 80) || null, UUID.test(String(req.body?.ministryId || "")) ? req.body.ministryId : null, monthly, startsOn, endsOn, total, req.user.id, contractId]
      );
      await log(t, req, "STANDING_ASKED", { supplierId: sup.id, detail: { ref, monthly, total, startsOn, endsOn } });
      return so;
    });
    res.status(201).json({ ok: true, id: row.id, ref: row.ref, total, steps: approvalSteps(total, settings) });
  });
  route("post", "/admin/purchase/standing/:id/decide", async (req, res) => {
    const so = await loadStanding(db, req, req.params.id);
    if (so.status !== "AWAITING_APPROVAL") throw fail(409, "This standing order is not waiting for approval.");
    const decision = req.body?.decision === "REJECT" ? "REJECTED" : req.body?.decision === "APPROVE" ? "APPROVED" : null;
    if (!decision) throw fail(422, "Approve or decline.");
    const settings = await loadSettings(church(req));
    const approved = (await db.any("select step from church_purchase_standing_approvals where standing_id=$1 and decision='APPROVED'", [so.id])).map((a) => a.step);
    const step = nextStep(so.total_limit, approved, settings);
    if (!step) throw fail(409, "Every step is already approved.");
    const pastors = await db.one("select count(*)::int as n from members where church_id=$1 and lower(role)='pastor'", [church(req)]);
    const roles = rolesForStep(step, { churchHasPastor: pastors.n > 0 });
    if (!roles.includes(role(req))) throw fail(403, `This step is for the ${STEP_LABELS[step].toLowerCase()}.`, "NOT_YOUR_STEP");
    const note = clean(req.body?.note, 1000) || null;
    if (decision === "APPROVED") {
      if (req.body?.notRelated !== true) throw fail(422, "Confirm you are not related to the supplier and gain nothing from this.", "DECLARE");
      const already = await db.oneOrNone("select 1 from church_purchase_standing_approvals where standing_id=$1 and member_pk=$2 and decision='APPROVED'", [so.id, req.user.id]);
      if ((so.requested_by === req.user.id || already) && (await othersWithRoles(roles, church(req), req.user.id)) > 0) {
        throw fail(403, so.requested_by === req.user.id ? "You set this up, so someone else must approve it." : "You already approved a step. Someone else gives this one.", "SECOND_PERSON");
      }
      if (step === "COUNCIL" && !clean(req.body?.councilMinute, 500)) throw fail(422, "Give the meeting and minute where the council or committee said yes.");
    } else if (!note) throw fail(422, "Say why, so the office knows.");
    const finished = await db.tx(async (t) => {
      await t.none(
        "insert into church_purchase_standing_approvals (church_id, standing_id, step, decision, member_pk, not_related, note) values ($1,$2,$3,$4,$5,$6,$7)",
        [church(req), so.id, step, decision, req.user.id, req.body?.notRelated === true, note]
      );
      if (step === "COUNCIL" && decision === "APPROVED") await t.none("update church_purchase_standing_orders set council_minute=$2 where id=$1", [so.id, clean(req.body.councilMinute, 500)]);
      const done = decision === "APPROVED" && !nextStep(so.total_limit, [...approved, step], settings);
      if (decision === "REJECTED") await t.none("update church_purchase_standing_orders set status='REJECTED', rejected_reason=$2 where id=$1", [so.id, note]);
      else if (done) await t.none("update church_purchase_standing_orders set status='ACTIVE', approved_at=now() where id=$1", [so.id]);
      await log(t, req, decision === "APPROVED" ? (done ? "STANDING_APPROVED" : "STANDING_STEP_APPROVED") : "STANDING_DECLINED", { supplierId: so.supplier_id, detail: { ref: so.ref, step } });
      return done;
    });
    res.json({ ok: true, step, status: decision === "REJECTED" ? "REJECTED" : finished ? "ACTIVE" : "AWAITING_APPROVAL" });
  });
  route("post", "/admin/purchase/standing/:id/end", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin ends a standing order.");
    const so = await loadStanding(db, req, req.params.id);
    if (!["AWAITING_APPROVAL", "ACTIVE"].includes(so.status)) throw fail(409, "This standing order has already ended.");
    const reason = clean(req.body?.reason, 500);
    if (!reason) throw fail(422, "Say why it ends.");
    await db.tx(async (t) => {
      await t.none("update church_purchase_standing_orders set status=$2, ended_at=now(), end_reason=$3 where id=$1", [so.id, so.status === "ACTIVE" ? "ENDED" : "CANCELLED", reason]);
      await log(t, req, "STANDING_ENDED", { supplierId: so.supplier_id, detail: { ref: so.ref, reason } });
    });
    res.json({ ok: true });
  });
  // This month's order from a standing order: an ordinary purchase, already approved, inside the monthly limit.
  route("post", "/admin/purchase/standing/:id/call-off", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin raises the month's order.");
    const amount = money(req.body?.amount);
    if (!(amount > 0)) throw fail(422, "Give this month's amount, in rand.");
    const created = await db.tx(async (t) => {
      const so = await t.oneOrNone("select *, starts_on::text as starts_iso, ends_on::text as ends_iso from church_purchase_standing_orders where id=$1 and church_id=$2 for update", [req.params.id, church(req)]);
      if (!so) throw fail(404, "That standing order was not found.");
      if (so.status !== "ACTIVE") throw fail(409, "This standing order is not approved, or has ended.");
      const today = new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10);
      const startsOn = so.starts_iso, endsOn = so.ends_iso; // as text: a JS Date of a date column shifts with the time zone
      if (today < startsOn || today > endsOn) throw fail(409, `This standing order runs from ${startsOn} to ${endsOn}.`);
      const used = await t.one(
        `select coalesce(sum(coalesce(o.amount, rq.estimate)),0)::float as used from church_purchase_requests rq left join church_purchase_orders o on o.request_id = rq.id
          where rq.standing_order_id=$1 and rq.status not in ('REJECTED','CANCELLED') and date_trunc('month', rq.created_at) = date_trunc('month', now())`,
        [so.id]
      );
      const room = standingRoom(so.monthly_limit, used.used);
      if (amount > room) throw fail(409, `That is more than is left this month (${randCents(room)} of ${randCents(so.monthly_limit)}). Ask to buy the rest in the ordinary way.`, "OVER_MONTH");
      const ref = await nextNumber(t, church(req), "REQUEST");
      const month = new Date().toLocaleDateString("en-ZA", { month: "long", year: "numeric" });
      const x = await t.one(
        `insert into church_purchase_requests (church_id, ref, title, details, reason, ministry_id, category, estimate, status, requested_by, submitted_at, approved_at, standing_order_id)
         values ($1,$2,$3,$4,$5,$6,$7,$8,'APPROVED',$9,now(),now(),$10) returning id, ref`,
        [church(req), ref, `${so.title} · ${month}`, so.details, `Standing order ${so.ref}, approved for ${randCents(so.monthly_limit)} a month`, so.ministry_id, so.category, amount, req.user.id, so.id]
      );
      const q = await t.one(
        "insert into church_purchase_quotes (church_id, request_id, supplier_id, amount, note, added_by) values ($1,$2,$3,$4,$5,$6) returning id",
        [church(req), x.id, so.supplier_id, amount, `Standing order ${so.ref}`, req.user.id]
      );
      await t.none("update church_purchase_requests set chosen_quote_id=$2 where id=$1", [x.id, q.id]);
      await log(t, req, "STANDING_CALL_OFF", { requestId: x.id, supplierId: so.supplier_id, detail: { standing: so.ref, amount, roomBefore: room } });
      return x;
    });
    res.status(201).json({ ok: true, id: created.id, ref: created.ref });
  });

  // ---- Step 4: the contracts register ----
  const contractFields = (b) => {
    const kind = String(b?.kind || "SERVICE").toUpperCase();
    const period = String(b?.amountPeriod || "MONTH").toUpperCase();
    const day = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || "")) ? v : null);
    const amt = b?.amount === "" || b?.amount == null ? null : money(b.amount);
    return {
      title: clean(b?.title, 160),
      counterparty: clean(b?.counterparty, 160) || null,
      kind: ["LEASE", "INSURANCE", "SERVICE", "SUPPLY", "OTHER"].includes(kind) ? kind : "SERVICE",
      startsOn: day(b?.startsOn),
      endsOn: day(b?.endsOn),
      noticeDays: Math.max(0, Math.min(365, Math.round(Number(b?.noticeDays ?? 30) || 0))),
      autoRenews: b?.autoRenews === true || b?.autoRenews === "true",
      amount: Number.isFinite(amt) ? amt : null,
      amountPeriod: ["MONTH", "YEAR", "ONCE"].includes(period) ? period : "MONTH",
      notes: clean(b?.notes, 2000) || null,
      supplierId: UUID.test(String(b?.supplierId || "")) ? b.supplierId : null,
    };
  };
  route("post", "/admin/purchase/contracts", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The church office keeps the contracts.");
    const f = contractFields(req.body);
    if (!f.title) throw fail(422, "Give the contract a name, for example Office printer lease.");
    if (f.startsOn && f.endsOn && f.endsOn < f.startsOn) throw fail(422, "The end date must be after the start date.");
    if (f.supplierId) await loadSupplier(db, req, f.supplierId);
    const file = fileFrom(req.body?.file, "the contract");
    const row = await db.tx(async (t) => {
      const c = await t.one(
        `insert into church_contracts (church_id, supplier_id, title, counterparty, kind, starts_on, ends_on, notice_days, auto_renews, amount, amount_period, notes, filename, mime_type, document, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) returning id`,
        [church(req), f.supplierId, f.title, f.counterparty, f.kind, f.startsOn, f.endsOn, f.noticeDays, f.autoRenews, f.amount, f.amountPeriod, f.notes, file?.name || null, file?.mime || null, file?.buf || null, req.user.id]
      );
      await log(t, req, "CONTRACT_ADDED", { supplierId: f.supplierId, detail: { title: f.title, endsOn: f.endsOn } });
      return c;
    });
    res.status(201).json({ ok: true, id: row.id });
  });
  route("patch", "/admin/purchase/contracts/:id", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The church office keeps the contracts.");
    if (!UUID.test(String(req.params.id))) throw fail(404, "Contract not found.");
    const f = contractFields(req.body);
    if (!f.title) throw fail(422, "Give the contract a name.");
    if (f.startsOn && f.endsOn && f.endsOn < f.startsOn) throw fail(422, "The end date must be after the start date.");
    if (f.supplierId) await loadSupplier(db, req, f.supplierId);
    const file = fileFrom(req.body?.file, "the contract");
    const n = await db.tx(async (t) => {
      const r2 = await t.result(
        `update church_contracts set supplier_id=$3, title=$4, counterparty=$5, kind=$6, starts_on=$7, ends_on=$8, notice_days=$9, auto_renews=$10, amount=$11, amount_period=$12, notes=$13,
                filename=coalesce($14, filename), mime_type=coalesce($15, mime_type), document=coalesce($16, document),
                reminded_for = case when ends_on is distinct from $8::date then null else reminded_for end, updated_at=now()
          where id=$1 and church_id=$2`,
        [req.params.id, church(req), f.supplierId, f.title, f.counterparty, f.kind, f.startsOn, f.endsOn, f.noticeDays, f.autoRenews, f.amount, f.amountPeriod, f.notes, file?.name || null, file?.mime || null, file?.buf || null]
      );
      if (r2.rowCount) await log(t, req, "CONTRACT_CHANGED", { supplierId: f.supplierId, detail: { title: f.title, endsOn: f.endsOn } });
      return r2.rowCount;
    });
    if (!n) throw fail(404, "Contract not found.");
    res.json({ ok: true });
  });
  route("post", "/admin/purchase/contracts/:id/end", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin ends a contract.");
    if (!UUID.test(String(req.params.id))) throw fail(404, "Contract not found.");
    const n = await db.tx(async (t) => {
      const r2 = await t.result("update church_contracts set status='ENDED', ended_at=now(), updated_at=now() where id=$1 and church_id=$2 and status='ACTIVE'", [req.params.id, church(req)]);
      if (r2.rowCount) await log(t, req, "CONTRACT_ENDED", { detail: { id: req.params.id, note: clean(req.body?.note, 500) || null } });
      return r2.rowCount;
    });
    if (!n) throw fail(404, "That contract was not found, or has already ended.");
    res.json({ ok: true });
  });
  route("get", "/admin/purchase/contracts/:id/file", async (req, res) => {
    if (!UUID.test(String(req.params.id))) throw fail(404, "Contract not found.");
    const d = await db.oneOrNone("select filename, mime_type, document from church_contracts where id=$1 and church_id=$2 and document is not null", [req.params.id, church(req)]);
    if (!d) throw fail(404, "No file on this contract.");
    res.setHeader("Content-Type", d.mime_type);
    res.setHeader("Content-Disposition", `inline; filename="${String(d.filename).replace(/"/g, "")}"`);
    res.setHeader("Cache-Control", "no-store");
    res.send(d.document);
  }, { write: false });

  route("get", "/admin/purchase/requests/:id/events", async (req, res) => {
    const x = await loadRequest(db, req, req.params.id);
    const events = await db.any(
      `select e.action, e.detail, e.created_at as "createdAt", p.full_name as "memberName" from church_purchase_events e left join members p on p.id=e.member_pk where e.request_id=$1 order by e.created_at`,
      [x.id]
    );
    res.json({ events });
  }, { write: false });

  // ---- the AGM report (founder 2026-10-27: "add the agm report") ----
  // What the church bought in a period, from whom and against which budget line, and whether the rules were kept:
  // quotes, the cheapest, emergencies, the council's yes, split orders, invoice differences and supplier bank changes.
  route("get", "/admin/purchase/report", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && !["pastor", "super"].includes(role(req))) throw fail(403, "The report is for the church office and the pastor.");
    const churchId = church(req);
    const now = new Date();
    const isDate = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v || ""));
    const from = isDate(req.query.from) ? req.query.from : `${now.getFullYear()}-01-01`;
    const to = isDate(req.query.to) ? req.query.to : now.toISOString().slice(0, 10);
    if (from > to) throw fail(422, "The start date must be before the end date.");
    const settings = await loadSettings(churchId);
    const P = [churchId, from, to];
    const [paid, asks, quoteCounts, approvals, bank, budgets, c] = await Promise.all([
      db.any(
        `select r.id, r.ref, r.title, r.category, m.name as ministry, r.emergency, r.needed_by as "neededBy", r.choose_reason as "chooseReason",
                r.one_quote_reason as "oneQuoteReason", r.split_note as "splitNote", r.council_minute as "councilMinute", r.council_date as "councilDate",
                o.po_number as po, o.amount::float as "orderAmount", (o.invoice_amount - o.credit_total)::float as amount, o.invoice_number as invoice, o.paid_on as "paidOn",
                o.received_at as "receivedAt", o.received_all as "receivedAll", o.invoice_differs as differs, o.difference_reason as "differenceReason",
                o.bank_matched_at as "bankMatchedAt", s.name as supplier, p.full_name as "paidBy"
           from church_purchase_orders o
           join church_purchase_requests r on r.id = o.request_id
           join church_suppliers s on s.id = o.supplier_id
           left join church_ministries m on m.id = r.ministry_id
           left join members p on p.id = o.paid_by
          where o.church_id=$1 and o.status='PAID' and o.paid_on between $2::date and $3::date
          order by o.paid_on, o.po_number`, P),
      db.any(
        `select r.status, count(*)::int as n, coalesce(sum(r.estimate),0)::float as total from church_purchase_requests r
          where r.church_id=$1 and r.created_at::date between $2::date and $3::date group by 1`, P),
      db.any("select q.request_id as id, count(*)::int as n, min(q.amount)::float as cheapest from church_purchase_quotes q where q.church_id=$1 group by 1", [churchId]),
      db.any(
        `select a.request_id as id, a.step, a.decision, p.full_name as name from church_purchase_approvals a left join members p on p.id=a.member_pk
          where a.church_id=$1 and a.decision='APPROVED' order by a.created_at`, [churchId]),
      db.any(
        `select e.action, e.created_at as at, s.name as supplier, e.detail from church_purchase_events e join church_suppliers s on s.id=e.supplier_id
          where e.church_id=$1 and e.action in ('SUPPLIER_BANK_GIVEN','SUPPLIER_BANK_CONFIRMED') and e.created_at::date between $2::date and $3::date order by e.created_at`, P),
      db.any(
        `select category, sum(budget_amount)::float as budget from church_expense_budgets
          where church_id=$1 and period_month between date_trunc('month', $2::date)::date and date_trunc('month', $3::date)::date group by 1`, P).catch(() => []),
      db.oneOrNone("select name from churches where id=$1", [churchId]),
    ]);
    const qBy = Object.fromEntries(quoteCounts.map((q) => [q.id, q]));
    const aBy = approvals.reduce((m, a) => ((m[a.id] = m[a.id] || []).push(`${STEP_LABELS[a.step]}: ${a.name || "someone"}`), m), {});
    const rows = paid.map((x) => ({ ...x, quotes: qBy[x.id]?.n || 0, quotesNeeded: quotesNeeded(x.orderAmount, settings), approvedBy: (aBy[x.id] || []).join("; ") }));
    const sum = (list) => Math.round(list.reduce((t, x) => t + (Number(x.amount) || 0), 0) * 100) / 100;
    const group = (key) => {
      const m = new Map();
      rows.forEach((x) => { const k = x[key] || (key === "ministry" ? "Not for one ministry" : "No budget line"); const g = m.get(k) || { name: k, count: 0, total: 0 }; g.count += 1; g.total += Number(x.amount) || 0; m.set(k, g); });
      return [...m.values()].map((g) => ({ ...g, total: Math.round(g.total * 100) / 100 })).sort((a, b) => b.total - a.total);
    };
    const budgetBy = Object.fromEntries(budgets.map((b) => [String(b.category).toLowerCase(), b.budget]));
    const byLine = group("category").map((g) => ({ ...g, budget: budgetBy[String(g.name).toLowerCase()] ?? null }));
    const needThree = rows.filter((x) => x.quotesNeeded >= 3);
    const held = await db.oneOrNone("select count(*)::int as n, coalesce(sum(amount),0)::float as total from church_purchase_orders where church_id=$1 and status in ('SENT','RECEIVED','INVOICED')", [churchId]);
    const askBy = Object.fromEntries(asks.map((a) => [a.status, a]));
    res.json({
      churchName: c?.name || "",
      from, to, settings,
      summary: {
        paidCount: rows.length,
        paidTotal: sum(rows),
        heldCount: held?.n || 0,
        heldTotal: held?.total || 0,
        asked: asks.reduce((t, a) => t + a.n, 0),
        declined: askBy.REJECTED?.n || 0,
        cancelled: askBy.CANCELLED?.n || 0,
        threeQuotesNeeded: needThree.length,
        threeQuotesKept: needThree.filter((x) => x.quotes >= 3).length,
        bankMatched: rows.filter((x) => x.bankMatchedAt).length,
      },
      byMinistry: group("ministry"),
      byLine,
      bySupplier: group("supplier"),
      exceptions: {
        fewerQuotes: needThree.filter((x) => x.quotes < 3).map((x) => ({ ref: x.ref, title: x.title, amount: x.amount, quotes: x.quotes, reason: x.oneQuoteReason || "" })),
        notCheapest: rows.filter((x) => x.chooseReason).map((x) => ({ ref: x.ref, title: x.title, amount: x.amount, supplier: x.supplier, reason: x.chooseReason })),
        emergency: rows.filter((x) => x.emergency).map((x) => ({ ref: x.ref, title: x.title, amount: x.amount, approvedBy: x.approvedBy })),
        council: rows.filter((x) => x.councilMinute).map((x) => ({ ref: x.ref, title: x.title, amount: x.amount, minute: x.councilMinute, date: x.councilDate })),
        split: rows.filter((x) => x.splitNote).map((x) => ({ ref: x.ref, title: x.title, amount: x.amount, note: x.splitNote })),
        differences: rows.filter((x) => x.differs).map((x) => ({ ref: x.ref, title: x.title, order: x.orderAmount, invoice: x.amount, reason: x.differenceReason || "" })),
        notOnStatement: rows.filter((x) => !x.bankMatchedAt).map((x) => ({ ref: x.ref, po: x.po, title: x.title, amount: x.amount, paidOn: x.paidOn })),
        bankChanges: bank.map((b) => ({ at: b.at, supplier: b.supplier, what: b.action === "SUPPLIER_BANK_CONFIRMED" ? "Confirmed by a second person" : "New account typed in", bank: b.detail?.bankName || "", last4: b.detail?.last4 || "" })),
      },
      purchases: rows.map((x) => ({ ref: x.ref, po: x.po, paidOn: x.paidOn, title: x.title, ministry: x.ministry || "", line: x.category || "", supplier: x.supplier, invoice: x.invoice, amount: x.amount, quotes: x.quotes, approvedBy: x.approvedBy, paidBy: x.paidBy || "", onStatement: !!x.bankMatchedAt })),
    });
  }, { write: false });

  // ---- step 3: links a supplier opens to send a quote or the invoice ----
  route("post", "/admin/purchase/requests/:id/links", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "Only the church office sends supplier links.");
    const x = await loadRequest(db, req, req.params.id);
    const kind = req.body?.kind === "INVOICE" ? "INVOICE" : "QUOTE";
    let supplierId = String(req.body?.supplierId || "");
    if (kind === "INVOICE") {
      const o = await db.oneOrNone("select supplier_id, status from church_purchase_orders where request_id=$1", [x.id]);
      if (!o || ["PAID", "CANCELLED"].includes(o.status)) throw fail(409, "There is no open order for an invoice.");
      supplierId = o.supplier_id;
    } else if (x.status !== "QUOTING") throw fail(409, "Quotes can only be asked for before it goes for approval.");
    if (!UUID.test(supplierId)) throw fail(422, "Choose the supplier.");
    const sup = await db.oneOrNone("select id, name, email, contact_name from church_suppliers where id=$1 and church_id=$2 and active", [supplierId, church(req)]);
    if (!sup) throw fail(422, "Choose a supplier from the list.");
    const url = await supplierLink(db, { churchId: church(req), requestId: x.id, supplierId, kind, memberId: req.user.id });
    let emailed = false;
    if (req.body?.email === true) {
      if (!sup.email) throw fail(422, "This supplier has no email address. Copy the link and send it on WhatsApp.");
      const c = await db.oneOrNone("select name, contact_email from churches where id=$1", [church(req)]);
      const mail = buildBrandedInfoEmail({
        subject: kind === "QUOTE" ? `Quote asked for: ${x.title} (${c?.name || "a church"})` : `Send your invoice for ${x.title} (${c?.name || "a church"})`,
        recipientName: sup.contact_name || sup.name,
        headline: kind === "QUOTE" ? "Please quote" : "Send your invoice",
        intro: kind === "QUOTE" ? `${c?.name || "A church"} would like a quote from ${sup.name}.` : `When you invoice ${c?.name || "the church"}, send it with this link so it reaches the treasurer straight away.`,
        statusPill: kind === "QUOTE" ? "Quote" : "Invoice",
        details: [["What", x.title], ...(x.details ? [["Details", x.details]] : []), ["Needed by", x.needed_by ? new Date(x.needed_by).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" }) : "As soon as you can"]],
        notes: ["No account or password is needed. You can attach a PDF or a photo."],
        actionLabel: kind === "QUOTE" ? "Send the quote" : "Send the invoice",
        actionUrl: url,
      });
      emailed = await sendEmail({ to: sup.email, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null, idempotencyKey: `purchase-link-${kind}-${x.id}-${supplierId}-${Date.now()}` })
        .then(() => true).catch((e) => { console.error("[purchase] link email failed", e?.message || e); return false; });
    }
    await log(db, req, kind === "QUOTE" ? "QUOTE_LINK_SENT" : "INVOICE_LINK_SENT", { requestId: x.id, supplierId, detail: { emailed } });
    res.json({ ok: true, url, emailed, supplierName: sup.name });
  });

  // ---- step 2: receive, invoice, pay ----
  const loadOrder = async (t, req, requestId) => {
    const x = await loadRequest(t, req, requestId);
    const o = await t.oneOrNone("select * from church_purchase_orders where request_id=$1 and church_id=$2", [x.id, church(req)]);
    if (!o || o.status === "CANCELLED") throw fail(409, "This purchase has no order yet.");
    return { x, o };
  };
  const othersWithRoles = async (roles, churchId, meId) =>
    (await db.one(`select count(*)::int as n from members where church_id=$1 and id <> $2 and lower(role) = any($3) and deleted_at is null`, [churchId, meId, roles]).catch(() => ({ n: 1 }))).n;

  // The person who asked (or the office) confirms it arrived, with the delivery note. Equipment can join the asset register.
  route("post", "/admin/purchase/requests/:id/receive", async (req, res) => {
    const { x, o } = await loadOrder(db, req, req.params.id);
    if (x.requested_by !== req.user.id && !OFFICE_ROLES.has(role(req)) && role(req) !== "pastor") throw fail(403, "The person who asked, or the church office, confirms it arrived.");
    if (o.status === "PAID") throw fail(409, "This purchase is already paid.");
    if (o.received_all) throw fail(409, "It is already marked as all here.");
    const all = req.body?.all !== false;
    const note = clean(req.body?.note, 1000) || null;
    if (!all && !note) throw fail(422, "Say what is still missing.");
    const file = fileFrom(req.body?.file, "the delivery note");
    await db.tx(async (t) => {
      let assetId = o.asset_id;
      if (all && req.body?.addAsset === true && !assetId) {
        const a = await t.one(
          `insert into church_assets (church_id, name, category, description, quantity, unit_cost, purchase_date, notes, created_by, updated_by)
           values ($1,$2,$3,$4,1,$5,current_date,$6,$7,$7) returning id`,
          [church(req), clean(req.body?.assetName, 160) || x.title, x.category || null, x.details || null, o.amount, `Bought on ${o.po_number}`, req.user.id]
        );
        assetId = a.id;
      }
      const nextStatus = all ? (o.invoice_number ? "INVOICED" : "RECEIVED") : o.status;
      await t.none(
        `update church_purchase_orders set received_at=now(), received_by=$2, received_all=$3, received_note=$4,
                delivery_filename=coalesce($5, delivery_filename), delivery_mime=coalesce($6, delivery_mime), delivery_doc=coalesce($7, delivery_doc),
                asset_id=$8, status=$9 where id=$1`,
        [o.id, req.user.id, all, note, file?.name || null, file?.mime || null, file?.buf || null, assetId, nextStatus]
      );
      await log(t, req, all ? "RECEIVED" : "PART_RECEIVED", { requestId: x.id, detail: { po: o.po_number, note, asset: !!assetId && assetId !== o.asset_id } });
    });
    res.json({ ok: true });
  });

  // The supplier's invoice, checked against the order: a difference over 5% waits for the treasurer.
  route("post", "/admin/purchase/requests/:id/invoice", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin adds the supplier's invoice.");
    const { x, o } = await loadOrder(db, req, req.params.id);
    if (o.status === "PAID") throw fail(409, "This purchase is already paid.");
    const number = clean(req.body?.invoiceNumber, 60);
    const amount = money(req.body?.amount);
    const vat = req.body?.vat === "" || req.body?.vat == null ? 0 : money(req.body.vat);
    if (!number) throw fail(422, "Give the invoice number.");
    if (!(amount > 0)) throw fail(422, "Give the invoice total, in rand.");
    if (!(vat >= 0) || vat >= amount) throw fail(422, "The VAT must be less than the total.");
    const date = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.invoiceDate || "")) ? req.body.invoiceDate : null;
    const dueDate = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.dueDate || "")) ? req.body.dueDate : null;
    if (dueDate && date && dueDate < date) throw fail(422, "The due date cannot be before the invoice date.");
    const same = await db.oneOrNone(
      `select po_number from church_purchase_orders where church_id=$1 and supplier_id=$2 and id<>$3 and status<>'CANCELLED' and lower(invoice_number)=lower($4)`,
      [church(req), o.supplier_id, o.id, number]
    );
    if (same) throw fail(409, `Invoice ${number} from this supplier is already on ${same.po_number}.`, "DUPLICATE_INVOICE");
    const near = await db.oneOrNone(
      `select po_number, invoice_number from church_purchase_orders where church_id=$1 and supplier_id=$2 and id<>$3 and status<>'CANCELLED'
          and invoice_amount=$4 and invoice_at > now() - interval '14 days'`,
      [church(req), o.supplier_id, o.id, amount]
    );
    if (near && req.body?.notDuplicate !== true) throw fail(409, `${near.po_number} has an invoice for the same amount (${near.invoice_number}) in the last 14 days. Is this a different invoice?`, "MAYBE_DUPLICATE");
    const file = fileFrom(req.body?.file, "the invoice");
    const differs = invoiceDiffers(o.amount, amount, (await loadSettings(church(req))).tolerancePct / 100);
    await db.tx(async (t) => {
      await t.none(
        `update church_purchase_orders set invoice_number=$2, invoice_date=$3, invoice_amount=$4, invoice_vat=$5,
                invoice_filename=coalesce($6, invoice_filename), invoice_mime=coalesce($7, invoice_mime), invoice_doc=coalesce($8, invoice_doc),
                invoice_by=$9, invoice_at=now(), invoice_differs=$10, difference_accepted_by=null, difference_reason=null,
                invoice_due_date=$11,
                status=case when received_all then 'INVOICED' else status end
          where id=$1`,
        [o.id, number, date, amount, vat || 0, file?.name || null, file?.mime || null, file?.buf || null, req.user.id, differs, dueDate]
      );
      await log(t, req, "INVOICE_ADDED", { requestId: x.id, detail: { po: o.po_number, number, amount, order: Number(o.amount), differs } });
    });
    res.json({ ok: true, differs });
  });

  route("post", "/admin/purchase/requests/:id/accept-difference", async (req, res) => {
    const { x, o } = await loadOrder(db, req, req.params.id);
    if (!o.invoice_differs) throw fail(409, "The invoice matches the order.");
    if (!rolesForStep("TREASURER").includes(role(req))) throw fail(403, "The treasurer accepts a difference.");
    const reason = clean(req.body?.reason, 500);
    if (!reason) throw fail(422, "Say why the difference is right, for example delivery was added.");
    if (o.invoice_by === req.user.id && (await othersWithRoles(rolesForStep("TREASURER"), church(req), req.user.id)) > 0) throw fail(403, "You added this invoice, so someone else accepts the difference.", "SECOND_PERSON");
    await db.tx(async (t) => {
      await t.none("update church_purchase_orders set difference_accepted_by=$2, difference_reason=$3 where id=$1", [o.id, req.user.id, reason]);
      await log(t, req, "DIFFERENCE_ACCEPTED", { requestId: x.id, detail: { po: o.po_number, order: Number(o.amount), invoice: Number(o.invoice_amount), reason } });
    });
    res.json({ ok: true });
  });

  // Paid from the church's bank: an approved expense with the invoice as its receipt, the proof of payment to the supplier.
  // A supplier's credit note (gaps batch B, founder 2026-11-10): before payment it lowers what is owed; after payment the
  // refund is recorded as other income ("Supplier credit") for the bank inbox to match.
  route("post", "/admin/purchase/requests/:id/credit-note", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin adds a credit note.");
    const { x, o } = await loadOrder(db, req, req.params.id);
    if (!o.invoice_number) throw fail(409, "Add the supplier's invoice first; a credit note is against an invoice.");
    const number = clean(req.body?.number, 60);
    const amount = money(req.body?.amount);
    const reason = clean(req.body?.reason, 500);
    const date = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.date || "")) ? req.body.date : new Date().toISOString().slice(0, 10);
    if (!number) throw fail(422, "Give the credit note's number.");
    if (!(amount > 0)) throw fail(422, "Give the credit note's amount, in rand.");
    if (!reason) throw fail(422, "Say what it is for, for example two chairs returned.");
    const file = fileFrom(req.body?.file, "the credit note");
    const paid = o.status === "PAID";
    const s = await db.one("select name from church_suppliers where id=$1", [o.supplier_id]);
    const out = await db.tx(async (t) => {
      const fresh = await t.one("select invoice_amount, credit_total, status from church_purchase_orders where id=$1 for update", [o.id]);
      const creditedAfter = await t.one("select coalesce(sum(amount),0)::numeric as n from church_purchase_credit_notes where order_id=$1 and after_payment", [o.id]);
      const room = paid ? amountAfterCredits(Number(fresh.invoice_amount) - Number(fresh.credit_total), creditedAfter.n) : amountAfterCredits(fresh.invoice_amount, fresh.credit_total);
      if (amount > room) throw fail(422, `That is more than is left on the invoice (${randCents(room)}).`);
      let incomeId = null;
      if (paid) {
        const inc = await t.one(
          `insert into church_income (church_id, amount, category, payer, description, reference, source, income_date, created_by) values ($1,$2,'Supplier credit',$3,$4,$5,'PURCHASE_CREDIT',$6,$7) returning id`,
          [church(req), amount, s.name, `Credit note ${number} on ${o.po_number} · ${reason}`.slice(0, 1200), number, date, req.user.id]
        );
        incomeId = inc.id;
      } else {
        await t.none("update church_purchase_orders set credit_total = credit_total + $2 where id=$1", [o.id, amount]);
      }
      await t.none(
        `insert into church_purchase_credit_notes (church_id, request_id, order_id, number, credit_date, amount, reason, after_payment, income_id, filename, mime_type, document, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
        [church(req), x.id, o.id, number, date, amount, reason, paid, incomeId, file?.name || null, file?.mime || null, file?.buf || null, req.user.id]
      );
      await log(t, req, "CREDIT_NOTE", { requestId: x.id, supplierId: o.supplier_id, detail: { po: o.po_number, number, amount, afterPayment: paid } });
      return { afterPayment: paid, incomeId, leftToPay: paid ? 0 : amountAfterCredits(fresh.invoice_amount, Number(fresh.credit_total) + amount) };
    });
    res.status(201).json({ ok: true, ...out });
  });

  // Paying one order: shared by Record the payment and the payment file's "mark these paid" (gaps, 2026-11-10)
  const payOrder = async (req, requestId, body = {}, { matchBank = true } = {}) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin records the payment.");
    const { x, o } = await loadOrder(db, req, requestId);
    if (o.status === "PAID") throw fail(409, "This purchase is already paid.");
    if (!o.received_all) throw fail(409, "Confirm it arrived first.", "NOT_RECEIVED");
    if (!o.invoice_number) throw fail(409, "Add the supplier's invoice first.", "NO_INVOICE");
    if (o.invoice_differs && !o.difference_accepted_by) throw fail(409, "The invoice differs from the order by more than the church allows. The treasurer must accept the difference first.", "DIFFERS");
    const s = await db.one("select * from church_suppliers where id=$1", [o.supplier_id]);
    if (!s.bank_confirmed_at || s.pending_bank) throw fail(409, "Confirm the supplier's bank account first (a second person, from the bank letter).", "BANK_NOT_CONFIRMED");
    const paidOn = /^\d{4}-\d{2}-\d{2}$/.test(String(body?.paidOn || "")) ? body.paidOn : new Date().toISOString().slice(0, 10);
    const reference = clean(body?.reference, 120) || o.po_number;
    const pop = fileFrom(body?.file, "the proof of payment");
    const treasurer = await db.oneOrNone("select member_pk from church_purchase_approvals where request_id=$1 and step='TREASURER' and decision='APPROVED' order by created_at desc limit 1", [x.id]);
    const paidTo = { bankName: s.bank_name, last4: String(s.bank_account_number || "").slice(-4), accountHolder: s.bank_account_holder };
    // what is paid: the invoice less the supplier's credit notes on it (VAT in the same share)
    const net = amountAfterCredits(o.invoice_amount, o.credit_total);
    if (!(net > 0)) throw fail(409, "The credit notes cover the whole invoice: there is nothing to pay.", "NOTHING_TO_PAY");
    const netVat = Number(o.invoice_amount) > 0 ? Math.round((Number(o.invoice_vat || 0) * net / Number(o.invoice_amount)) * 100) / 100 : 0;
    const expense = await db.tx(async (t) => {
      const e = await t.one(
        `insert into church_expenses (church_id, amount, vat_amount, vat_rate, category, payee, description, reference, source, expense_date, notes, status,
                                      approved_at, approved_by, created_by, updated_by, ministry_id)
         values ($1,$2,$3,null,$4,$5,$6,$7,'PURCHASE',$8,$9,'APPROVED',now(),$10,$11,$11,$12) returning id`,
        [church(req), net, netVat, x.category || null, s.name, `${o.po_number} · ${x.title}`, o.invoice_number, paidOn,
          `Paid ${reference}. Approved through Purchase ${x.ref}.`, treasurer?.member_pk || req.user.id, req.user.id,
          x.ministry_id || null] // the ministry that asked: its spending counts against its own budget line
      );
      if (o.invoice_doc) {
        await t.none(
          "insert into church_expense_receipts (church_id, expense_id, filename, mime_type, document, uploaded_by) values ($1,$2,$3,$4,$5,$6)",
          [church(req), e.id, o.invoice_filename || `${o.invoice_number}.pdf`, o.invoice_mime || "application/pdf", o.invoice_doc, req.user.id]
        );
      }
      await t.none(
        "insert into church_expense_audit_logs (church_id, expense_id, action, actor_id, after_data, reason) values ($1,$2,'CREATE',$3,$4::jsonb,$5)",
        [church(req), e.id, req.user.id, JSON.stringify({ amount: net, invoiceAmount: Number(o.invoice_amount), credits: Number(o.credit_total || 0), payee: s.name, po: o.po_number, invoice: o.invoice_number }), `Paid through Purchase ${x.ref} (${o.po_number})`]
      );
      await t.none(
        `update church_purchase_orders set status='PAID', paid_at=now(), paid_on=$2, paid_by=$3, paid_reference=$4, pop_filename=$5, pop_mime=$6, pop_doc=$7,
                paid_to=$8::jsonb, expense_id=$9 where id=$1`,
        [o.id, paidOn, req.user.id, reference, pop?.name || null, pop?.mime || null, pop?.buf || null, JSON.stringify(paidTo), e.id]
      );
      await t.none("update church_purchase_requests set status='PAID', updated_at=now() where id=$1", [x.id]);
      await log(t, req, "PAID", { requestId: x.id, supplierId: s.id, detail: { po: o.po_number, amount: net, paidOn, reference, expenseId: e.id } });
      return e;
    });
    let emailed = false;
    if (s.email) {
      const c = await db.oneOrNone("select name, contact_email from churches where id=$1", [church(req)]);
      const mail = buildBrandedInfoEmail({
        subject: `Payment for ${o.invoice_number} (${o.po_number}) from ${c?.name || "a church"}`,
        recipientName: s.contact_name || s.name,
        headline: "Payment sent",
        intro: `${c?.name || "The church"} has paid your invoice.`,
        statusPill: "Paid",
        details: [
          ["Invoice", o.invoice_number],
          ["Order", o.po_number],
          ["Amount", randCents(net)],
          ...(Number(o.credit_total) > 0 ? [["Credit notes taken off", randCents(o.credit_total)]] : []),
          ["Paid on", new Date(paidOn + "T12:00:00").toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" })],
          ["Reference", reference],
          ["Into", `${s.bank_name || "Your bank"} ···${paidTo.last4}`],
        ],
        notes: [pop ? "The proof of payment is attached." : "", "It can take one to two working days to reach your account."].filter(Boolean),
      });
      emailed = await sendEmail({
        to: s.email, subject: mail.subject, html: mail.html, text: mail.text, replyTo: c?.contact_email || null, fromName: c?.name || null,
        idempotencyKey: `purchase-paid-${o.id}`,
        attachments: pop ? [{ filename: pop.name, content: pop.buf.toString("base64") }] : null,
      }).then(() => true).catch((e) => { console.error("[purchase] payment email failed", e?.message || e); return false; });
    }
    const matched = matchBank ? await matchPurchaseBankLines(db, church(req)).catch((e) => { console.error("[purchase] bank match failed", e?.message || e); return 0; }) : 0;
    return { ok: true, expenseId: expense.id, emailed, bankMatched: matched > 0, po: o.po_number, amount: net };
  };
  route("post", "/admin/purchase/requests/:id/pay", async (req, res) => res.json(await payOrder(req, req.params.id, req.body || {})));

  // The bank's bulk-payment file for supplier invoices ready to pay (gaps, founder 2026-11-10). Churpay still moves no
  // money: the treasurer uploads the file to the church's bank, then marks the same invoices paid here.
  const readyOrders = async (req, ids) => {
    const list = (Array.isArray(ids) ? ids : String(ids || "").split(",")).map((v) => String(v).trim()).filter((v) => UUID.test(v)).slice(0, 100);
    if (!list.length) throw fail(422, "Choose the invoices to pay.");
    const rows = await db.any(
      `select o.request_id as "requestId", o.po_number as po, o.revision, o.invoice_number as invoice, (o.invoice_amount - o.credit_total)::float as amount, o.received_all as "receivedAll",
              o.invoice_differs as differs, o.difference_accepted_by as accepted, o.status,
              s.name, s.bank_name as "bankName", s.bank_account_number as "accountNumber", s.bank_branch_code as "branchCode", s.bank_account_holder as "accountHolder",
              (s.bank_confirmed_at is not null and s.pending_bank is null) as "bankReady"
         from church_purchase_orders o join church_suppliers s on s.id = o.supplier_id
        where o.church_id=$1 and o.request_id = any($2::uuid[])`,
      [church(req), list]
    );
    const blocked = rows.filter((r) => r.status === "PAID" || !r.receivedAll || !r.invoice || (r.differs && !r.accepted) || !r.bankReady);
    if (blocked.length) throw fail(409, `Not ready to pay: ${blocked.map((r) => r.po).join(", ")}. Each needs everything here, the invoice in, any difference accepted and a confirmed bank account.`, "NOT_READY");
    if (rows.length !== list.length) throw fail(404, "Some of those invoices were not found.");
    return rows;
  };
  route("get", "/admin/purchase/payment-file.csv", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin makes the payment file.");
    const rows = await readyOrders(req, req.query?.ids);
    const q = (v) => { const t = String(v ?? ""); return /[",\n\r]/.test(t) ? `"${t.replace(/"/g, '""')}"` : t; };
    const lines = [["supplier_name", "account_holder", "bank_name", "branch_code", "account_number", "account_type", "amount", "reference"].join(",")];
    for (const r of rows) lines.push([r.name, r.accountHolder || r.name, r.bankName || "", r.branchCode || "", r.accountNumber || "", "CURRENT", Number(r.amount).toFixed(2), String(r.po).slice(0, 20)].map(q).join(","));
    await db.tx((t) => log(t, req, "PAYMENT_FILE", { detail: { orders: rows.map((r) => r.po), total: rows.reduce((sum, r) => sum + Number(r.amount), 0) } }));
    res.setHeader("Content-Type", "text/csv; charset=utf-8");
    res.setHeader("Content-Disposition", `attachment; filename="supplier-payments-${new Date().toISOString().slice(0, 10)}.csv"`);
    res.setHeader("Cache-Control", "no-store");
    res.send(`${lines.join("\n")}\n`);
  }, { write: false });
  route("post", "/admin/purchase/pay-batch", async (req, res) => {
    if (!OFFICE_ROLES.has(role(req))) throw fail(403, "The treasurer or an admin records the payment.");
    const rows = await readyOrders(req, req.body?.requestIds);
    const done = [], failed = [];
    for (const r of rows) {
      try { done.push(await payOrder(req, r.requestId, { paidOn: req.body?.paidOn, reference: r.po }, { matchBank: false })); }
      catch (e) { failed.push({ po: r.po, error: e.message }); }
    }
    const matched = await matchPurchaseBankLines(db, church(req)).catch(() => 0);
    res.json({ ok: failed.length === 0, paid: done.length, failed, bankMatched: matched });
  });

  route("get", "/admin/purchase/requests/:id/document/:kind", async (req, res) => {
    const cols = { delivery: ["delivery_filename", "delivery_mime", "delivery_doc"], invoice: ["invoice_filename", "invoice_mime", "invoice_doc"], payment: ["pop_filename", "pop_mime", "pop_doc"] }[req.params.kind];
    if (!cols) throw fail(404, "Document not found.");
    const x = await loadRequest(db, req, req.params.id);
    const d = await db.oneOrNone(`select ${cols[0]} as name, ${cols[1]} as mime, ${cols[2]} as doc from church_purchase_orders where request_id=$1 and church_id=$2 and ${cols[2]} is not null`, [x.id, church(req)]);
    if (!d) throw fail(404, "There is no file for this.");
    res.setHeader("Content-Type", d.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `inline; filename="${String(d.name || req.params.kind).replace(/[^\w.\- ]+/g, "_")}"`);
    res.send(d.doc);
  }, { write: false });

  return r;
}

// ---- step 3: the supplier link (/o/s/<token>, public/supplier.html; /o/ already reaches the API through nginx) ----
const PUBLIC_BASE = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
/** The link for this supplier on this ask: made once, then reused. */
export async function supplierLink(t, { churchId, requestId, supplierId, kind, memberId = null }) {
  const row = await t.one(
    `insert into church_purchase_links (token, church_id, request_id, supplier_id, kind, created_by)
     values ($1,$2,$3,$4,$5,$6)
     on conflict (request_id, supplier_id, kind) do update set expires_at = greatest(church_purchase_links.expires_at, now() + interval '60 days')
     returning token`,
    [crypto.randomBytes(18).toString("base64url"), churchId, requestId, supplierId, kind, memberId]
  );
  return `${PUBLIC_BASE()}/o/s/${row.token}`;
}

export function createPurchasePublicRouter({ db }) {
  const r = express.Router();
  const load = async (token) => {
    if (!/^[A-Za-z0-9_-]{16,40}$/.test(String(token || ""))) throw fail(404, "This link is not right. Ask the church for a new one.");
    const l = await db.oneOrNone(
      `select l.*, c.name as church_name, c.contact_email, s.name as supplier_name, s.email as supplier_email,
              x.ref, x.title, x.details, x.needed_by, x.status as request_status, x.church_id as x_church,
              o.id as order_id, o.po_number, o.amount as order_amount, o.status as order_status, o.invoice_number, o.supplier_id as order_supplier,
              q.id as quote_id, q.amount as quote_amount
         from church_purchase_links l
         join churches c on c.id = l.church_id
         join church_suppliers s on s.id = l.supplier_id
         join church_purchase_requests x on x.id = l.request_id
         left join church_purchase_orders o on o.request_id = l.request_id
         left join church_purchase_quotes q on q.request_id = l.request_id and q.supplier_id = l.supplier_id
        where l.token = $1`,
      [token]
    );
    if (!l) throw fail(404, "This link is not right. Ask the church for a new one.");
    if (l.expires_at < new Date()) throw fail(410, "This link has expired. Ask the church for a new one.");
    return l;
  };
  const open = (l) => (l.kind === "QUOTE" ? l.request_status === "QUOTING" : !!l.order_id && l.order_supplier === l.supplier_id && !["PAID", "CANCELLED"].includes(l.order_status));
  const wrap = (fn) => async (req, res) => {
    try { await fn(req, res); } catch (e) {
      const status = e.status || (e.code === "23505" ? 409 : 500);
      if (status === 500) console.error("[purchase/public]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not send that. Please try again." : e.status ? e.message : "That invoice number is already with this church." });
    }
  };
  // the supplier's own details (step 4): the same /o/s/<token> page, from its own table
  const loadDetails = async (token) => {
    if (!/^[A-Za-z0-9_-]{16,40}$/.test(String(token || ""))) return null;
    const l = await db.oneOrNone(
      `select l.*, c.name as church_name, c.contact_email, s.name as supplier_name, s.contact_name, s.email, s.phone, s.vat_number, s.address, s.cipc_number,
              s.bank_name, right(coalesce(s.bank_account_number,''),4) as bank_last4, s.pending_bank is not null as bank_waiting, s.payment_terms_days
         from church_supplier_detail_links l join churches c on c.id = l.church_id join church_suppliers s on s.id = l.supplier_id
        where l.token=$1 and s.active`,
      [token]
    );
    if (l && l.expires_at < new Date()) throw fail(410, "This link has expired. Ask the church for a new one.");
    return l;
  };
  r.get("/public/purchase-link/:token", wrap(async (req, res) => {
    const d = await loadDetails(req.params.token);
    if (d) {
      return res.json({
        kind: "DETAILS", open: true, churchName: d.church_name, supplierName: d.supplier_name, churchEmail: d.contact_email || null,
        supplier: { contactName: d.contact_name || "", email: d.email || "", phone: d.phone || "", vatNumber: d.vat_number || "", address: d.address || "", cipcNumber: d.cipc_number || "",
          bank: d.bank_name ? `${d.bank_name} ···${d.bank_last4}` : "", bankWaiting: !!d.bank_waiting },
        docKinds: SUPPLIER_DOC_KINDS,
      });
    }
    const l = await load(req.params.token);
    res.json({
      kind: l.kind,
      open: open(l),
      churchName: l.church_name,
      supplierName: l.supplier_name,
      ref: l.kind === "INVOICE" ? l.po_number : l.ref,
      title: l.title,
      details: l.details,
      neededBy: l.needed_by,
      orderAmount: l.kind === "INVOICE" ? Number(l.order_amount) : null,
      sent: l.kind === "QUOTE" ? (l.quote_amount != null ? Number(l.quote_amount) : null) : l.invoice_number || null,
      churchEmail: l.contact_email || null,
    });
  }));
  r.post("/public/purchase-link/:token", wrap(async (req, res) => {
    const d = await loadDetails(req.params.token);
    if (d) {
      const b = req.body || {};
      const email = clean(b.email, 160).toLowerCase();
      if (email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) throw fail(422, "That email address does not look right.");
      const bank = { bankName: clean(b.bankName, 80), accountNumber: clean(b.accountNumber, 30).replace(/\s+/g, ""), branchCode: clean(b.branchCode, 12).replace(/\s+/g, ""), accountHolder: clean(b.accountHolder, 120) };
      const givesBank = !!(bank.bankName || bank.accountNumber);
      if (givesBank && (!bank.bankName || !/^\d{6,16}$/.test(bank.accountNumber) || !bank.accountHolder)) throw fail(422, "Give the bank, the account number (digits only) and the account holder, as on your bank letter.");
      const docs = (Array.isArray(b.documents) ? b.documents : []).slice(0, 5).map((x) => ({ kind: String(x?.kind || "").toUpperCase(), expiresOn: /^\d{4}-\d{2}-\d{2}$/.test(String(x?.expiresOn || "")) ? x.expiresOn : null, file: fileFrom(x?.file, "the document") }));
      if (docs.some((x) => !SUPPLIER_DOC_KINDS[x.kind] || !x.file)) throw fail(422, "Choose what each document is and attach it.");
      if (givesBank && !docs.some((x) => x.kind === "BANK_LETTER")) throw fail(422, "Attach your bank letter with the bank account. The church checks the account against it.");
      await db.tx(async (t) => {
        await t.none(
          `update church_suppliers set contact_name=coalesce(nullif($2,''), contact_name), email=coalesce(nullif($3,''), email), phone=coalesce(nullif($4,''), phone),
                  vat_number=coalesce(nullif($5,''), vat_number), address=coalesce(nullif($6,''), address), cipc_number=coalesce(nullif($7,''), cipc_number),
                  details_from_supplier_at=now(), updated_at=now()
            where id=$1`,
          [d.supplier_id, clean(b.contactName, 120), email, clean(b.phone, 40), clean(b.vatNumber, 30), clean(b.address, 300), clean(b.cipcNumber, 40)]
        );
        // a bank account from the supplier waits for a church person to check it against the bank letter
        if (givesBank) await t.none("update church_suppliers set pending_bank=$2::jsonb, pending_bank_by=null, pending_bank_at=now() where id=$1", [d.supplier_id, JSON.stringify(bank)]);
        for (const x of docs) {
          await t.none(
            "insert into church_supplier_documents (church_id, supplier_id, kind, filename, mime_type, document, expires_on, from_supplier) values ($1,$2,$3,$4,$5,$6,$7,true)",
            [d.church_id, d.supplier_id, x.kind, x.file.name, x.file.mime, x.file.buf, x.expiresOn]
          );
        }
        await t.none("update church_supplier_detail_links set used_at=now(), used_count=used_count+1 where token=$1", [d.token]);
        await t.none(
          "insert into church_purchase_events (church_id, supplier_id, action, detail) values ($1,$2,'SUPPLIER_DETAILS_FROM_SUPPLIER',$3::jsonb)",
          [d.church_id, d.supplier_id, JSON.stringify({ bank: givesBank, documents: docs.map((x) => x.kind) })]
        );
      });
      return res.json({ ok: true, bankWaiting: givesBank });
    }
    const l = await load(req.params.token);
    if (!open(l)) throw fail(409, l.kind === "QUOTE" ? "The church has finished collecting quotes for this." : "This order is closed. Contact the church.");
    const file = fileFrom(req.body?.file, l.kind === "QUOTE" ? "the quote" : "the invoice");
    if (l.kind === "QUOTE") {
      const amount = money(req.body?.amount);
      if (!(amount > 0)) throw fail(422, "Give your price, in rand.");
      const days = req.body?.deliveryDays === "" || req.body?.deliveryDays == null ? null : Math.round(Number(req.body.deliveryDays));
      if (days != null && !(days >= 0 && days <= 365)) throw fail(422, "Delivery days must be between 0 and 365.");
      await db.tx(async (t) => {
        // sending again replaces the supplier's earlier quote on this ask
        await t.none("delete from church_purchase_quotes where request_id=$1 and supplier_id=$2", [l.request_id, l.supplier_id]);
        await t.none(
          `insert into church_purchase_quotes (church_id, request_id, supplier_id, amount, delivery_days, note, filename, mime_type, document, from_supplier)
           values ($1,$2,$3,$4,$5,$6,$7,$8,$9,true)`,
          [l.church_id, l.request_id, l.supplier_id, amount, days, clean(req.body?.note, 500) || null, file?.name || null, file?.mime || null, file?.buf || null]
        );
        await t.none("update church_purchase_links set used_at=now(), used_count=used_count+1 where token=$1", [l.token]);
        await t.none(
          "insert into church_purchase_events (church_id, request_id, supplier_id, action, detail) values ($1,$2,$3,'QUOTE_FROM_SUPPLIER',$4::jsonb)",
          [l.church_id, l.request_id, l.supplier_id, JSON.stringify({ amount, file: !!file, replaced: l.quote_id != null })]
        );
      });
      return res.json({ ok: true });
    }
    const number = clean(req.body?.invoiceNumber, 60);
    const amount = money(req.body?.amount);
    const vat = req.body?.vat === "" || req.body?.vat == null ? 0 : money(req.body.vat);
    if (!number) throw fail(422, "Give your invoice number.");
    if (!(amount > 0)) throw fail(422, "Give the invoice total, in rand.");
    if (!(vat >= 0) || vat >= amount) throw fail(422, "The VAT must be less than the total.");
    if (!file) throw fail(422, "Attach the invoice as a PDF or a photo.");
    const same = await db.oneOrNone(
      "select po_number from church_purchase_orders where church_id=$1 and supplier_id=$2 and id<>$3 and status<>'CANCELLED' and lower(invoice_number)=lower($4)",
      [l.church_id, l.supplier_id, l.order_id, number]
    );
    if (same) throw fail(409, `Invoice ${number} is already with this church, on ${same.po_number}.`);
    const date = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.invoiceDate || "")) ? req.body.invoiceDate : null;
    const tol = purchaseSettings(await db.oneOrNone("select * from church_purchase_settings where church_id=$1", [l.church_id])).tolerancePct / 100;
    const differs = invoiceDiffers(l.order_amount, amount, tol);
    await db.tx(async (t) => {
      await t.none(
        `update church_purchase_orders set invoice_number=$2, invoice_date=$3, invoice_amount=$4, invoice_vat=$5, invoice_filename=$6, invoice_mime=$7, invoice_doc=$8,
                invoice_by=null, invoice_at=now(), invoice_from_supplier=true, invoice_differs=$9, difference_accepted_by=null, difference_reason=null,
                status=case when received_all then 'INVOICED' else status end
          where id=$1`,
        [l.order_id, number, date, amount, vat || 0, file.name, file.mime, file.buf, differs]
      );
      await t.none("update church_purchase_links set used_at=now(), used_count=used_count+1 where token=$1", [l.token]);
      await t.none(
        "insert into church_purchase_events (church_id, request_id, supplier_id, action, detail) values ($1,$2,$3,'INVOICE_FROM_SUPPLIER',$4::jsonb)",
        [l.church_id, l.request_id, l.supplier_id, JSON.stringify({ po: l.po_number, number, amount, differs })]
      );
    });
    res.json({ ok: true });
  }));
  return r;
}
