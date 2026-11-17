// Paying the Churpay subscription by invoice and EFT (Growth and Church+).
//
// A church admin (or the owner, for the church) issues an invoice for the next period of the church's plan. The church
// pays into Churpay's bank account with the invoice number as the reference. The owner marks the invoice paid, which
// extends the subscription through the same applySubscriptionPaymentEvent a Paystack card payment uses.
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import PDFDocument from "pdfkit";
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import {
  applySubscriptionPaymentEvent,
  churchSubscriptionPlanConfig,
  loadChurchSubscription,
  normalizeChurchSubscriptionPlanCode,
} from "./church-subscriptions.js";
import { messagePack } from "./messaging-pricing.js";
import { markTopupPaid } from "./message-packs.js";
import { churchBranchAddon } from "./branch-pricing.js";
import { churchPayrollAddon } from "./payroll-pricing.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ASSETS = path.resolve(__dirname, "../public/assets");
const FONT_REGULAR = path.join(ASSETS, "fonts/Figtree-Regular.ttf");
const FONT_MEDIUM = path.join(ASSETS, "fonts/Figtree-Medium.ttf");
const WORDMARK = path.join(ASSETS, "brand/churpay-wordmark.png");
// new look (founder 2026-11-18): ink, hairlines and a soft grey box; the coral and navy are gone (artDark is ink now)
const TONE = Object.freeze({ ink: "#121514", muted: "#5B6360", faint: "#8A918E", line: "#E1E4E1", pale: "#F0F2F0", artDark: "#121514", teal: "#067A6C" });
const VAT_RATE = 0.15;
const TOKEN_TTL_MS = 90 * 24 * 60 * 60 * 1000;

export const SUBSCRIPTION_INVOICE_PAID_METHODS = Object.freeze(["EFT", "CASH_DEPOSIT", "OTHER"]); // what the owner may choose; CARD is recorded by the payment itself
const PLAN_WORDS = Object.freeze({
  GROWTH_MONTHLY: "Churpay Growth · monthly",
  GROWTH_ANNUAL: "Churpay Growth · annual",
  CHURCH_PLUS_MONTHLY: "Churpay Church+ · monthly",
  CHURCH_PLUS_ANNUAL: "Churpay Church+ · annual",
});

function text(value, max = 240) {
  return String(value ?? "").replace(/\s+/g, " ").trim().slice(0, max);
}
function multiline(value, max = 400) {
  return String(value ?? "").split(/\r?\n/).map((line) => text(line, 120)).filter(Boolean).join("\n").slice(0, max);
}
function fail(message, code, status = 400) {
  return Object.assign(new Error(message), { code, status });
}
function tokenSecret() {
  return process.env.RECEIPT_TOKEN_SECRET || process.env.JWT_SECRET || "";
}

// ── Churpay's own details ───────────────────────────────────────────────────────────────────────────────────────
const SETTINGS_FIELDS = Object.freeze({
  legalName: "legal_name", tradingName: "trading_name", registrationNumber: "registration_number", vatNumber: "vat_number",
  address: "address", contactEmail: "contact_email", contactPhone: "contact_phone", bankName: "bank_name",
  bankAccountHolder: "bank_account_holder", bankAccountNumber: "bank_account_number", bankBranchCode: "bank_branch_code",
  bankAccountType: "bank_account_type",
});

function shapeSettings(row) {
  const out = { paymentTermsDays: Number(row?.payment_terms_days ?? 7), updatedAt: row?.updated_at || null, updatedBy: row?.updated_by || null };
  for (const [key, column] of Object.entries(SETTINGS_FIELDS)) out[key] = row?.[column] || "";
  out.ready = billingSettingsReady(out);
  return out;
}

/** An invoice can be paid only when it says who it is from and which account to pay into. */
export function billingSettingsReady(settings) {
  return ["legalName", "bankName", "bankAccountHolder", "bankAccountNumber", "bankBranchCode"].every((key) => text(settings?.[key]).length > 0);
}

export async function loadBillingSettings(client = db) {
  return shapeSettings(await client.oneOrNone("select * from platform_billing_settings where id = 1"));
}

export async function saveBillingSettings(body = {}, actor = null) {
  const values = {};
  for (const [key, column] of Object.entries(SETTINGS_FIELDS)) {
    values[column] = key === "address" ? multiline(body[key]) : text(body[key], 160);
  }
  if (values.bank_account_number && !/^[0-9 ]{5,20}$/.test(values.bank_account_number)) throw fail("The account number should be digits only.", "INVALID_ACCOUNT_NUMBER");
  if (values.bank_branch_code && !/^[0-9]{4,8}$/.test(values.bank_branch_code)) throw fail("The branch code should be 4 to 8 digits.", "INVALID_BRANCH_CODE");
  const terms = Math.trunc(Number(body.paymentTermsDays ?? 7));
  const columns = Object.keys(values);
  const row = await db.one(
    `insert into platform_billing_settings (id, ${columns.join(", ")}, payment_terms_days, updated_by, updated_at)
     values (1, ${columns.map((_, i) => `$${i + 1}`).join(", ")}, $${columns.length + 1}, $${columns.length + 2}, now())
     on conflict (id) do update set ${columns.map((c) => `${c} = excluded.${c}`).join(", ")},
       payment_terms_days = excluded.payment_terms_days, updated_by = excluded.updated_by, updated_at = now()
     returning *`,
    [...columns.map((c) => values[c] || null), Number.isFinite(terms) ? Math.min(Math.max(terms, 0), 60) : 7, text(actor, 160) || null]
  );
  return shapeSettings(row);
}

// ── Invoices ────────────────────────────────────────────────────────────────────────────────────────────────────
function shapeInvoice(row) {
  if (!row) return null;
  return {
    id: row.id,
    churchId: row.church_id,
    churchName: row.church_name || row.bill_to?.name || null,
    invoiceNumber: row.invoice_number,
    kind: row.kind || "PLAN",
    topupId: row.topup_id || null,
    planCode: row.plan_code,
    planLabel: row.kind === "MESSAGE_PACK" ? `Churpay ${messagePack(row.plan_code)?.label || "extra messages"}` : row.kind === "ADDON" ? (row.plan_code === "PURCHASE_ANNUAL" ? "Churpay Purchase add-on · a year" : "Churpay Purchase add-on · a month") : PLAN_WORDS[row.plan_code] || row.plan_code,
    periodStart: row.period_start,
    periodEnd: row.period_end,
    amountCents: Number(row.amount_cents),
    amount: Number(row.amount_cents) / 100,
    extraBranches: Number(row.extra_branches || 0),
    branchAddonCents: Number(row.branch_addon_cents || 0),
    extraPayrollStaff: Number(row.extra_payroll_staff || 0),
    payrollAddonCents: Number(row.payroll_addon_cents || 0),
    vatCents: Number(row.vat_cents || 0),
    currency: row.currency || "ZAR",
    status: row.status,
    overdue: row.status === "ISSUED" && new Date(row.due_at).getTime() < Date.now(),
    issuedAt: row.issued_at,
    dueAt: row.due_at,
    billTo: row.bill_to || {},
    seller: row.seller || {},
    issuedByType: row.issued_by_type,
    paidAt: row.paid_at,
    paidAmountCents: row.paid_amount_cents == null ? null : Number(row.paid_amount_cents),
    paidMethod: row.paid_method,
    paidReference: row.paid_reference,
    paidNote: row.paid_note,
    emailedAt: row.emailed_at || null,
    emailedTo: row.emailed_to || null,
    voidedAt: row.voided_at,
    voidReason: row.void_reason,
  };
}

/** The period an invoice pays for: it starts where the church's paid-up (or free) time ends, never in the past. */
export function nextInvoicePeriod(subscription, plan, now = new Date()) {
  const end = subscription?.currentPeriodEnd ? new Date(subscription.currentPeriodEnd) : null;
  const trialEnd = subscription?.trialEndsAt ? new Date(subscription.trialEndsAt) : null;
  const covered = [end, subscription?.status === "TRIALING" ? trialEnd : null].filter((d) => d && Number.isFinite(d.getTime()) && d.getTime() > now.getTime());
  const start = covered.length ? new Date(Math.max(...covered.map((d) => d.getTime()))) : new Date(now.getTime());
  const finish = new Date(start.getTime());
  if (plan.interval === "year") finish.setUTCFullYear(finish.getUTCFullYear() + 1);
  else finish.setUTCMonth(finish.getUTCMonth() + 1);
  return { start, end: finish };
}

export async function issueSubscriptionInvoice({ churchId, planCode = null, actorType = "ADMIN", actor = null } = {}) {
  const settings = await loadBillingSettings();
  if (!settings.ready) throw fail("Paying by invoice is not set up yet. Please pay by card, or ask Churpay support for an invoice.", "INVOICING_NOT_READY", 409);

  const church = await db.oneOrNone(
    `select c.id, c.name, c.address_line1, c.address_line2, c.city, c.province, c.postal_code, c.contact_name, c.contact_email,
            (select m.email from members m where m.church_id = c.id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_email
     from churches c where c.id = $1`,
    [churchId]
  );
  if (!church) throw fail("Church not found.", "CHURCH_NOT_FOUND", 404);

  const subscription = await loadChurchSubscription(churchId);
  const plan = churchSubscriptionPlanConfig(normalizeChurchSubscriptionPlanCode(planCode || subscription?.planCode));
  // A price the owner agreed with this church (discount) applies to the plan it was agreed for.
  const agreed = Number(subscription?.priceCents);
  const planCents = subscription?.planCode === plan.code && Number.isFinite(agreed) && agreed > 0 ? Math.trunc(agreed) : plan.priceCents;
  // branches beyond what the plan includes are a line of their own (R149 a month each)
  const branches = await churchBranchAddon(churchId, plan.code);
  // and payroll staff beyond what the plan includes (R25 a month each)
  const payroll = await churchPayrollAddon(churchId, plan.code);
  const amountCents = planCents + branches.addonCents + payroll.addonCents;
  const vatCents = text(settings.vatNumber) ? Math.round((amountCents * VAT_RATE) / (1 + VAT_RATE)) : 0;
  const now = new Date();
  const period = nextInvoicePeriod(subscription, plan, now);
  const termsEnd = new Date(now.getTime() + settings.paymentTermsDays * 86400000);
  const dueAt = period.start.getTime() > termsEnd.getTime() ? period.start : termsEnd;

  const billTo = {
    name: church.name,
    address: [church.address_line1, church.address_line2, [church.city, church.postal_code].filter(Boolean).join(" "), church.province].map((l) => text(l, 120)).filter(Boolean),
    contactName: text(church.contact_name, 120),
    email: text(church.contact_email || church.admin_email, 160),
  };
  const { ready: _ready, updatedAt: _at, updatedBy: _by, ...seller } = settings;

  return db.tx(async (t) => {
    await t.one("select pg_advisory_xact_lock(hashtext($1))", [`subscription-invoice:${churchId}`]);
    const open = await t.oneOrNone("select * from church_subscription_invoices where church_id = $1 and status = 'ISSUED' and coalesce(kind, 'PLAN') = 'PLAN' for update", [churchId]);
    if (open && open.plan_code === plan.code && Number(open.amount_cents) === amountCents) return { invoice: shapeInvoice({ ...open, church_name: church.name }), reused: true };
    if (open) {
      await t.none("update church_subscription_invoices set status = 'VOID', voided_at = now(), void_reason = $2, updated_at = now() where id = $1", [open.id, "Replaced by a new invoice"]);
    }
    const seq = await t.one("select nextval('church_subscription_invoice_seq') as n");
    const number = `CP-${now.getUTCFullYear()}-${String(seq.n).padStart(5, "0")}`;
    const row = await t.one(
      `insert into church_subscription_invoices
         (church_id, invoice_number, plan_code, period_start, period_end, amount_cents, vat_cents, currency, due_at, bill_to, seller, issued_by_type, issued_by, extra_branches, branch_addon_cents, extra_payroll_staff, payroll_addon_cents)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13,$14,$15,$16,$17) returning *`,
      [churchId, number, plan.code, period.start, period.end, amountCents, vatCents, plan.currency || "ZAR", dueAt, JSON.stringify(billTo), JSON.stringify(seller), text(actorType, 12).toUpperCase() || "ADMIN", text(actor, 160) || null, branches.extra, branches.addonCents, payroll.extra, payroll.addonCents]
    );
    return { invoice: shapeInvoice({ ...row, church_name: church.name }), reused: false };
  });
}

/**
 * Extra WhatsApp/SMS messages paid by EFT: an invoice for the pack and the pack itself, waiting for the money.
 * One open pack invoice per church; asking again for the same pack returns it, a different pack replaces it.
 */
export async function issueMessagePackInvoice({ churchId, packCode, actorType = "ADMIN", actor = null, createdBy = null } = {}) {
  const pack = messagePack(packCode);
  if (!pack) throw fail("Choose a message pack.", "MESSAGE_PACK_REQUIRED");
  const { settings, church, billTo, seller } = await loadInvoiceParties(churchId);
  if (!settings.ready) throw fail("Paying by invoice is not set up yet. Please pay by card.", "INVOICING_NOT_READY", 409);
  const vatCents = text(settings.vatNumber) ? Math.round((pack.priceCents * VAT_RATE) / (1 + VAT_RATE)) : 0;
  const now = new Date();
  const dueAt = new Date(now.getTime() + settings.paymentTermsDays * 86400000);
  return db.tx(async (t) => {
    await t.one("select pg_advisory_xact_lock(hashtext($1))", [`message-pack-invoice:${churchId}`]);
    const open = await t.oneOrNone("select * from church_subscription_invoices where church_id = $1 and status = 'ISSUED' and kind = 'MESSAGE_PACK' for update", [churchId]);
    if (open && open.plan_code === pack.code) return { invoice: shapeInvoice({ ...open, church_name: church.name }), reused: true };
    if (open) {
      await t.none("update church_subscription_invoices set status = 'VOID', voided_at = now(), void_reason = 'Replaced by a new invoice', updated_at = now() where id = $1", [open.id]);
      await t.none("update church_message_topups set status = 'CANCELLED', updated_at = now() where invoice_id = $1 and status = 'PENDING'", [open.id]);
    }
    const seq = await t.one("select nextval('church_subscription_invoice_seq') as n");
    const number = `CP-${now.getUTCFullYear()}-${String(seq.n).padStart(5, "0")}`;
    const row = await t.one(
      `insert into church_subscription_invoices
         (church_id, invoice_number, plan_code, period_start, period_end, amount_cents, vat_cents, currency, due_at, bill_to, seller, issued_by_type, issued_by, kind)
       values ($1,$2,$3,$4,$4,$5,$6,'ZAR',$7,$8::jsonb,$9::jsonb,$10,$11,'MESSAGE_PACK') returning *`,
      [churchId, number, pack.code, now, pack.priceCents, vatCents, dueAt, JSON.stringify(billTo), JSON.stringify(seller), text(actorType, 12).toUpperCase() || "ADMIN", text(actor, 160) || null]
    );
    const topup = await t.one(
      `insert into church_message_topups (church_id, pack_code, units, amount_cents, method, reference, invoice_id, created_by)
       values ($1,$2,$3,$4,'EFT',$5,$6,$7) returning id`,
      [churchId, pack.code, pack.units, pack.priceCents, number, row.id, createdBy]
    );
    const linked = await t.one("update church_subscription_invoices set topup_id = $2 where id = $1 returning *", [row.id, topup.id]);
    return { invoice: shapeInvoice({ ...linked, church_name: church.name }), reused: false };
  });
}

/**
 * The Purchase add-on on Growth (founder 2026-10-27): R199 a month or R1 990 a year, for the period given. One open
 * add-on invoice per church; asking again returns it.
 */
export async function issueAddonInvoice({ churchId, planCode, amountCents, periodStart, periodEnd, actorType = "ADMIN", actor = null } = {}) {
  const { settings, church, billTo, seller } = await loadInvoiceParties(churchId);
  if (!settings.ready) throw fail("Paying by invoice is not set up yet. Ask Churpay to switch Purchase on.", "INVOICING_NOT_READY", 409);
  const vatCents = text(settings.vatNumber) ? Math.round((amountCents * VAT_RATE) / (1 + VAT_RATE)) : 0;
  const now = new Date();
  const dueAt = new Date(Math.max(now.getTime(), new Date(periodStart).getTime()) + settings.paymentTermsDays * 86400000);
  return db.tx(async (t) => {
    await t.one("select pg_advisory_xact_lock(hashtext($1))", [`addon-invoice:${churchId}`]);
    const open = await t.oneOrNone("select * from church_subscription_invoices where church_id = $1 and status = 'ISSUED' and kind = 'ADDON' for update", [churchId]);
    if (open && open.plan_code === planCode) return { invoice: shapeInvoice({ ...open, church_name: church.name }), reused: true };
    if (open) await t.none("update church_subscription_invoices set status = 'VOID', voided_at = now(), void_reason = 'Replaced by a new invoice', updated_at = now() where id = $1", [open.id]);
    const seq = await t.one("select nextval('church_subscription_invoice_seq') as n");
    const number = `CP-${now.getUTCFullYear()}-${String(seq.n).padStart(5, "0")}`;
    const row = await t.one(
      `insert into church_subscription_invoices
         (church_id, invoice_number, plan_code, period_start, period_end, amount_cents, vat_cents, currency, due_at, bill_to, seller, issued_by_type, issued_by, kind)
       values ($1,$2,$3,$4,$5,$6,$7,'ZAR',$8,$9::jsonb,$10::jsonb,$11,$12,'ADDON') returning *`,
      [churchId, number, planCode, periodStart, periodEnd, amountCents, vatCents, dueAt, JSON.stringify(billTo), JSON.stringify(seller), text(actorType, 12).toUpperCase() || "ADMIN", text(actor, 160) || null]
    );
    return { invoice: shapeInvoice({ ...row, church_name: church.name }), reused: false };
  });
}

async function loadInvoiceParties(churchId) {
  const settings = await loadBillingSettings();
  const church = await db.oneOrNone(
    `select c.id, c.name, c.address_line1, c.address_line2, c.city, c.province, c.postal_code, c.contact_name, c.contact_email,
            (select m.email from members m where m.church_id = c.id and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' order by m.created_at limit 1) as admin_email
     from churches c where c.id = $1`,
    [churchId]
  );
  if (!church) throw fail("Church not found.", "CHURCH_NOT_FOUND", 404);
  const billTo = {
    name: church.name,
    address: [church.address_line1, church.address_line2, [church.city, church.postal_code].filter(Boolean).join(" "), church.province].map((l) => text(l, 120)).filter(Boolean),
    contactName: text(church.contact_name, 120),
    email: text(church.contact_email || church.admin_email, 160),
  };
  const { ready: _ready, updatedAt: _at, updatedBy: _by, ...seller } = settings;
  return { settings, church, billTo, seller };
}

/**
 * The invoice for a payment that has already been made by card: issued PAID, once per Paystack payment.
 * Called after every successful card payment, and by the owner for a period that was paid before invoices existed.
 */
export async function recordPaidCardInvoice({ churchId, planCode, periodStart, periodEnd, amountCents, paidAt = null, reference, actorType = "SYSTEM", actor = null } = {}) {
  const ref = text(reference, 120);
  if (!ref) throw fail("A card payment needs its payment reference.", "REFERENCE_REQUIRED");
  const amount = Math.round(Number(amountCents));
  if (!Number.isFinite(amount) || amount <= 0) throw fail("The amount paid is missing.", "INVALID_AMOUNT");
  const start = new Date(periodStart); const end = new Date(periodEnd);
  if (!Number.isFinite(start.getTime()) || !Number.isFinite(end.getTime()) || end <= start) throw fail("The paid period is not known.", "INVALID_PERIOD");
  const existing = await db.oneOrNone("select i.*, c.name as church_name from church_subscription_invoices i join churches c on c.id = i.church_id where i.church_id = $1 and i.paid_reference = $2 and i.status = 'PAID' and i.paid_method = 'CARD'", [churchId, ref]);
  if (existing) return { invoice: shapeInvoice(existing), reused: true };
  const { settings, church, billTo, seller } = await loadInvoiceParties(churchId);
  const plan = churchSubscriptionPlanConfig(normalizeChurchSubscriptionPlanCode(planCode));
  const vatCents = text(settings.vatNumber) ? Math.round((amount * VAT_RATE) / (1 + VAT_RATE)) : 0;
  const when = paidAt && Number.isFinite(new Date(paidAt).getTime()) ? new Date(paidAt) : new Date();
  return db.tx(async (t) => {
    const seq = await t.one("select nextval('church_subscription_invoice_seq') as n");
    const number = `CP-${when.getUTCFullYear()}-${String(seq.n).padStart(5, "0")}`;
    const row = await t.oneOrNone(
      `insert into church_subscription_invoices
         (church_id, invoice_number, plan_code, period_start, period_end, amount_cents, vat_cents, currency, status, issued_at, due_at,
          bill_to, seller, issued_by_type, issued_by, paid_at, paid_amount_cents, paid_method, paid_reference, paid_marked_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,'PAID',$9,$9,$10::jsonb,$11::jsonb,$12,$13,$9,$6,'CARD',$14,$13)
       on conflict (church_id, paid_reference) where status = 'PAID' and paid_method = 'CARD' do nothing
       returning *`,
      [churchId, number, plan.code, start, end, amount, vatCents, plan.currency || "ZAR", when, JSON.stringify(billTo), JSON.stringify(seller), text(actorType, 12).toUpperCase() || "SYSTEM", text(actor, 160) || null, ref]
    );
    if (row) return { invoice: shapeInvoice({ ...row, church_name: church.name }), reused: false };
    const again = await t.one("select i.*, c.name as church_name from church_subscription_invoices i join churches c on c.id = i.church_id where i.church_id = $1 and i.paid_reference = $2 and i.status = 'PAID' and i.paid_method = 'CARD'", [churchId, ref]);
    return { invoice: shapeInvoice(again), reused: true };
  });
}

/** The invoice for the period a card-paying church is in now, from its subscription and its last card payment. */
export async function recordCurrentCardPeriodInvoice({ churchId, actorType = "SUPER", actor = null } = {}) {
  const sub = await db.oneOrNone("select plan_code, status, provider, provider_last_payment_id, current_period_start, current_period_end, price_cents from church_subscriptions where church_id = $1", [churchId]);
  if (!sub || sub.status !== "ACTIVE" || String(sub.provider || "").toLowerCase() !== "paystack" || !sub.provider_last_payment_id) {
    throw fail("This church has no card payment for its current period. Issue an unpaid invoice instead.", "NO_CARD_PAYMENT", 409);
  }
  const payment = await db.oneOrNone(
    `select amount, updated_at from payment_intents where church_id = $1 and provider_payment_id = $2 and upper(status) = 'PAID' order by updated_at desc limit 1`,
    [churchId, sub.provider_last_payment_id]
  );
  if (!payment) throw fail("The card payment for this period could not be found.", "NO_CARD_PAYMENT", 409);
  return recordPaidCardInvoice({
    churchId, planCode: sub.plan_code, periodStart: sub.current_period_start, periodEnd: sub.current_period_end,
    amountCents: Math.round(Number(payment.amount) * 100), paidAt: payment.updated_at, reference: sub.provider_last_payment_id, actorType, actor,
  });
}

/**
 * Invoice history: one PAID invoice for every card payment made before invoices existed. The period comes from the
 * subscription's own record of that payment (the PAYMENT_OK audit entry); a payment older than that record is given
 * one plan interval from the day it was paid. Oldest first, so invoice numbers follow the payments. Safe to run again.
 */
export async function backfillCardPaymentInvoices({ churchId = null, actor = "invoice history backfill" } = {}) {
  const rows = await db.manyOrNone(
    `select pi.church_id as "churchId", pi.amount, pi.updated_at as "paidAt", pi.provider_payment_id as reference, l.after_json as after
     from payment_intents pi
     left join lateral (
       select after_json from church_subscription_audit_logs a
       where a.church_id = pi.church_id and a.action = 'PAYMENT_OK' and a.event_key = 'PAYMENT_OK:' || pi.provider_payment_id limit 1
     ) l on true
     where pi.source = 'CHURPAY_GROWTH_SUBSCRIPTION' and upper(pi.status) = 'PAID' and lower(coalesce(pi.provider,'')) = 'paystack'
       and coalesce(pi.provider_payment_id,'') <> '' and ($1::uuid is null or pi.church_id = $1::uuid)
     order by pi.updated_at asc`,
    [churchId]
  );
  const out = { payments: rows.length, created: 0, existing: 0, failed: 0, errors: [] };
  for (const row of rows) {
    try {
      const planCode = normalizeChurchSubscriptionPlanCode(row.after?.planCode);
      const plan = churchSubscriptionPlanConfig(planCode);
      let start = row.after?.currentPeriodStart ? new Date(row.after.currentPeriodStart) : null;
      let end = row.after?.currentPeriodEnd ? new Date(row.after.currentPeriodEnd) : null;
      if (!start || !end || !Number.isFinite(start.getTime()) || !Number.isFinite(end.getTime()) || end <= start) {
        start = new Date(row.paidAt); end = new Date(start.getTime());
        if (plan.interval === "year") end.setUTCFullYear(end.getUTCFullYear() + 1); else end.setUTCMonth(end.getUTCMonth() + 1);
      }
      const made = await recordPaidCardInvoice({ churchId: row.churchId, planCode, periodStart: start, periodEnd: end, amountCents: Math.round(Number(row.amount) * 100), paidAt: row.paidAt, reference: row.reference, actorType: "SYSTEM", actor });
      if (made.reused) out.existing += 1; else out.created += 1;
    } catch (err) {
      out.failed += 1; out.errors.push({ reference: row.reference, error: err?.message || String(err) });
    }
  }
  return out;
}

/** Email the invoice PDF link to the church: its admins and its contact address. */
export async function sendSubscriptionInvoiceEmail({ invoiceId, actor = null } = {}) {
  const invoice = await getSubscriptionInvoice(invoiceId);
  if (!invoice) throw fail("Invoice not found.", "INVOICE_NOT_FOUND", 404);
  if (invoice.status === "VOID") throw fail("A voided invoice cannot be sent.", "INVOICE_VOID", 409);
  const people = await db.manyOrNone(
    `select lower(m.email) as email, m.full_name as name from members m where m.church_id = $1 and lower(m.role) = 'admin' and coalesce(m.email,'') <> '' and m.deleted_at is null
     union select lower(c.contact_email), c.contact_name from churches c where c.id = $1 and coalesce(c.contact_email,'') <> ''`,
    [invoice.churchId]
  );
  const seen = new Set(); const recipients = people.filter((p) => p.email && !seen.has(p.email) && seen.add(p.email));
  if (!recipients.length) throw fail("This church has no admin or contact email on file.", "NO_RECIPIENT", 409);
  const paid = invoice.status === "PAID"; const url = subscriptionInvoicePdfUrl(invoice);
  const pack = invoice.kind === "MESSAGE_PACK";
  const addon = invoice.kind === "ADDON";
  const period = pack ? "Extra messages, they do not expire" : `${day(invoice.periodStart)} to ${day(invoice.periodEnd)}`;
  for (const person of recipients) {
    const message = buildBrandedInfoEmail({
      subject: paid ? `Your Churpay invoice ${invoice.invoiceNumber} · paid` : `Your Churpay invoice ${invoice.invoiceNumber} · due ${day(invoice.dueAt)}`,
      recipientName: person.name || "Church admin",
      headline: paid ? "Your invoice, paid" : "Your invoice",
      intro: addon
        ? (paid
          ? `Here is the invoice for ${invoice.churchName}'s Purchase add-on, ${period}. It is paid: it is for your records.`
          : `Here is the invoice for ${invoice.churchName}'s Purchase add-on, ${period}. Please pay by EFT with ${invoice.invoiceNumber} as the reference.`)
        : pack
        ? (paid
          ? `Here is the invoice for ${invoice.churchName}'s ${invoice.planLabel.replace("Churpay ", "")}. It is paid and the messages are added.`
          : `Here is the invoice for ${invoice.churchName}'s ${invoice.planLabel.replace("Churpay ", "")}. Please pay by EFT with ${invoice.invoiceNumber} as the reference; the messages are added as soon as Churpay confirms the money arrived.`)
        : paid
        ? `Here is the invoice for ${invoice.churchName}'s ${invoice.planLabel.replace("Churpay ", "")} plan, ${period}. It is already paid${invoice.paidMethod === "CARD" ? " by card" : ""}, so there is nothing to do: it is for your records.`
        : `Here is the invoice for ${invoice.churchName}'s ${invoice.planLabel.replace("Churpay ", "")} plan, ${period}. Please pay by EFT with ${invoice.invoiceNumber} as the reference.`,
      statusPill: paid ? "PAID" : "INVOICE",
      details: [["Invoice", invoice.invoiceNumber], [pack || addon ? "For" : "Plan", invoice.planLabel.replace("Churpay ", "")], [pack ? "Messages" : "Period", period], ...(invoice.branchAddonCents ? [["Extra branches", `${invoice.extraBranches} · ${rand(invoice.branchAddonCents)}`]] : []), ...(invoice.payrollAddonCents ? [["Extra payroll staff", `${invoice.extraPayrollStaff} · ${rand(invoice.payrollAddonCents)}`]] : []), ["Amount", rand(invoice.amountCents)], paid ? ["Paid", `${day(invoice.paidAt)}${invoice.paidReference ? ` · reference ${invoice.paidReference}` : ""}`] : ["Due", day(invoice.dueAt)]],
      notes: [paid ? "You will find every invoice in the portal under Admin, Subscription." : addon ? "Purchase stays on while Churpay confirms the money, usually within one working day." : pack ? "The messages are added when Churpay confirms the money arrived, usually within one working day." : "Your plan is extended when Churpay confirms the money arrived, usually within one working day."],
      actionLabel: "Open the invoice (PDF)",
      actionUrl: url,
    });
    await sendEmail({ to: person.email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `subscription-invoice:${invoice.id}:${person.email}:${new Date().toISOString().slice(0, 13)}` });
  }
  const to = recipients.map((p) => p.email).join(", ");
  await db.none("update church_subscription_invoices set emailed_at = now(), emailed_to = $2, updated_at = now() where id = $1", [invoice.id, `${to}${actor ? ` · by ${text(actor, 120)}` : ""}`.slice(0, 500)]);
  return { invoice: { ...invoice, emailedAt: new Date().toISOString(), emailedTo: to }, recipients: recipients.map((p) => p.email) };
}

export async function listSubscriptionInvoices({ churchId = null, status = null, limit = 50 } = {}) {
  const where = []; const params = [];
  if (churchId) { params.push(churchId); where.push(`i.church_id = $${params.length}`); }
  if (status) { params.push(String(status).toUpperCase()); where.push(`i.status = $${params.length}`); }
  params.push(Math.min(Math.max(Math.trunc(Number(limit) || 50), 1), 200));
  const rows = await db.manyOrNone(
    `select i.*, c.name as church_name from church_subscription_invoices i join churches c on c.id = i.church_id
     ${where.length ? `where ${where.join(" and ")}` : ""}
     order by (i.status = 'ISSUED') desc, i.issued_at desc limit $${params.length}`,
    params
  );
  return rows.map(shapeInvoice);
}

export async function getSubscriptionInvoice(id, { churchId = null } = {}) {
  const row = await db.oneOrNone(
    `select i.*, c.name as church_name from church_subscription_invoices i join churches c on c.id = i.church_id
     where i.id = $1 and ($2::uuid is null or i.church_id = $2::uuid)`,
    [id, churchId]
  );
  return shapeInvoice(row);
}

export async function voidSubscriptionInvoice({ id, reason = "", actor = null } = {}) {
  const row = await db.oneOrNone(
    "update church_subscription_invoices set status = 'VOID', voided_at = now(), void_reason = $2, updated_at = now() where id = $1 and status = 'ISSUED' returning *",
    [id, text(`${reason}${actor ? ` · ${actor}` : ""}`, 300) || "Voided by Churpay"]
  );
  if (!row) throw fail("Only an unpaid invoice can be voided.", "INVOICE_NOT_OPEN", 409);
  if (row.kind === "MESSAGE_PACK") await db.none("update church_message_topups set status = 'CANCELLED', updated_at = now() where invoice_id = $1 and status = 'PENDING'", [row.id]);
  return shapeInvoice(row);
}

/** The money arrived: close the invoice and extend the subscription, exactly as a card payment would. */
export async function markSubscriptionInvoicePaid({ id, amountCents = null, method = "EFT", reference = "", note = "", paidAt = null, actor = null } = {}) {
  const paidMethod = SUBSCRIPTION_INVOICE_PAID_METHODS.includes(String(method).toUpperCase()) ? String(method).toUpperCase() : "EFT";
  const when = paidAt && Number.isFinite(new Date(paidAt).getTime()) ? new Date(paidAt) : new Date();
  if (when.getTime() > Date.now() + 86400000) throw fail("The payment date cannot be in the future.", "INVALID_PAID_AT");
  const open = await db.oneOrNone("select * from church_subscription_invoices where id = $1", [id]);
  if (!open) throw fail("Invoice not found.", "INVOICE_NOT_FOUND", 404);
  if (open.status !== "ISSUED") throw fail(open.status === "PAID" ? "This invoice is already marked paid." : "This invoice was voided.", "INVOICE_NOT_OPEN", 409);
  const received = amountCents == null || amountCents === "" ? Number(open.amount_cents) : Math.round(Number(amountCents));
  if (!Number.isFinite(received) || received <= 0) throw fail("Enter the amount received.", "INVALID_AMOUNT");
  if (received < Number(open.amount_cents)) throw fail("The amount received is less than the invoice. Ask the church for the balance, or void this invoice and issue one for the agreed price.", "SHORT_PAYMENT", 409);

  const claimed = await db.oneOrNone(
    `update church_subscription_invoices
     set status = 'PAID', paid_at = $2, paid_amount_cents = $3, paid_method = $4, paid_reference = $5, paid_note = $6, paid_marked_by = $7, updated_at = now()
     where id = $1 and status = 'ISSUED' returning *`,
    [id, when, received, paidMethod, text(reference, 120) || null, text(note, 300) || null, text(actor, 160) || null]
  );
  if (!claimed) throw fail("This invoice was just closed by someone else.", "INVOICE_NOT_OPEN", 409);
  if (claimed.kind === "ADDON") {
    // the Purchase add-on: paid up to the invoice's period end, the plan is untouched
    try {
      const { applyAddonInvoicePaid } = await import("./purchase-billing.js");
      await applyAddonInvoicePaid(claimed);
      return { invoice: shapeInvoice(claimed) };
    } catch (err) {
      await db.none(
        "update church_subscription_invoices set status = 'ISSUED', paid_at = null, paid_amount_cents = null, paid_method = null, paid_reference = null, paid_note = null, paid_marked_by = null, updated_at = now() where id = $1",
        [id]
      );
      throw err;
    }
  }
  if (claimed.kind === "MESSAGE_PACK") {
    // a message pack: the money adds the messages, the plan is untouched
    try {
      const done = await markTopupPaid({ topupId: claimed.topup_id, reference: claimed.topup_id ? null : claimed.invoice_number, amountCents: received, providerPaymentId: claimed.invoice_number, paidAt: when });
      return { invoice: shapeInvoice(claimed), topup: done.topup };
    } catch (err) {
      await db.none(
        "update church_subscription_invoices set status = 'ISSUED', paid_at = null, paid_amount_cents = null, paid_method = null, paid_reference = null, paid_note = null, paid_marked_by = null, updated_at = now() where id = $1",
        [id]
      );
      throw err;
    }
  }
  try {
    const result = await applySubscriptionPaymentEvent({
      churchId: claimed.church_id,
      eventType: "PAYMENT_OK",
      planCode: claimed.plan_code,
      provider: "eft",
      providerPaymentId: claimed.invoice_number,
      eventKey: `EFT_INVOICE:${claimed.id}`,
      payload: { invoiceId: claimed.id, invoiceNumber: claimed.invoice_number, method: paidMethod, reference: text(reference, 120) || null },
      actorType: "SUPER",
      amountCents: received,
      currency: claimed.currency || "ZAR",
    });
    return { invoice: shapeInvoice(claimed), subscription: result?.subscription || result || null };
  } catch (err) {
    await db.none(
      "update church_subscription_invoices set status = 'ISSUED', paid_at = null, paid_amount_cents = null, paid_method = null, paid_reference = null, paid_note = null, paid_marked_by = null, updated_at = now() where id = $1",
      [id]
    );
    throw err;
  }
}

// ── A link that opens the PDF from an email, without signing in ─────────────────────────────────────────────────
export function createSubscriptionInvoiceToken(invoiceId, now = Date.now()) {
  const payload = `${invoiceId}.${now + TOKEN_TTL_MS}`;
  const mac = crypto.createHmac("sha256", tokenSecret()).update(`subscription-invoice:${payload}`).digest("base64url");
  return `${Buffer.from(payload).toString("base64url")}.${mac}`;
}

export function verifySubscriptionInvoiceToken(token, invoiceId, now = Date.now()) {
  try {
    if (!tokenSecret()) return false;
    const [body, mac] = String(token || "").split(".");
    const payload = Buffer.from(body || "", "base64url").toString("utf8");
    const expected = crypto.createHmac("sha256", tokenSecret()).update(`subscription-invoice:${payload}`).digest("base64url");
    if (!mac || mac.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(mac), Buffer.from(expected))) return false;
    const [id, expires] = payload.split(".");
    return id === String(invoiceId) && Number(expires) > now;
  } catch {
    return false;
  }
}

export function subscriptionInvoicePdfUrl(invoice, base = process.env.PUBLIC_BASE_URL || "https://api.churpay.com") {
  return `${String(base).replace(/\/+$/, "")}/api/public/subscription-invoices/${invoice.id}/pdf?token=${createSubscriptionInvoiceToken(invoice.id)}`;
}

// ── The PDF ─────────────────────────────────────────────────────────────────────────────────────────────────────
const rand = (cents) => { const [whole, dec] = (Math.round(Number(cents)) / 100).toFixed(2).split("."); return `R ${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${dec}`; };
const day = (value) => new Intl.DateTimeFormat("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: "Africa/Johannesburg" }).format(new Date(value));

export function buildSubscriptionInvoicePdf(invoice) {
  return new Promise((resolve, reject) => {
    const figtree = fs.existsSync(FONT_REGULAR) && fs.existsSync(FONT_MEDIUM);
    const doc = new PDFDocument({ size: "A4", margin: 56, font: figtree ? FONT_REGULAR : "Helvetica", info: { Title: `Invoice ${invoice.invoiceNumber}`, Author: "Churpay" } });
    const R = figtree ? FONT_REGULAR : "Helvetica"; const M = figtree ? FONT_MEDIUM : "Helvetica-Bold";
    const chunks = []; doc.on("data", (c) => chunks.push(c)); doc.on("end", () => resolve(Buffer.concat(chunks))); doc.on("error", reject);
    const L = 56; const W = doc.page.width - 112; const seller = invoice.seller || {}; const bill = invoice.billTo || {};
    const taxInvoice = !!text(seller.vatNumber);

    if (fs.existsSync(WORDMARK)) doc.image(WORDMARK, L, 52, { height: 26 });
    doc.font(M).fontSize(24).fillColor(TONE.ink).text(taxInvoice ? "Tax invoice" : "Invoice", L, 50, { width: W, align: "right" });
    doc.font(R).fontSize(10.5).fillColor(TONE.muted).text(invoice.invoiceNumber, L, 80, { width: W, align: "right" });
    const stamp = invoice.status === "PAID" ? "Paid" : invoice.status === "VOID" ? "Void" : invoice.overdue ? "Overdue" : "Unpaid";
    doc.font(M).fontSize(10).fillColor(invoice.status === "PAID" ? TONE.teal : TONE.artDark).text(stamp.toUpperCase(), L, 96, { width: W, align: "right", characterSpacing: 0.8 });

    let y = 136;
    const block = (title, lines, x, width) => {
      doc.font(M).fontSize(8.5).fillColor(TONE.artDark).text(title.toUpperCase(), x, y, { characterSpacing: 0.8 });
      let yy = y + 14;
      lines.filter(Boolean).forEach((line, i) => { doc.font(i === 0 ? M : R).fontSize(i === 0 ? 11.5 : 10).fillColor(i === 0 ? TONE.ink : TONE.muted).text(line, x, yy, { width }); yy = doc.y + 2; });
      return yy;
    };
    const half = W / 2 - 12;
    const fromEnd = block("From", [seller.legalName || "Churpay", seller.tradingName && seller.tradingName !== seller.legalName ? `Trading as ${seller.tradingName}` : "", ...String(seller.address || "").split("\n"), seller.registrationNumber ? `Registration ${seller.registrationNumber}` : "", taxInvoice ? `VAT number ${seller.vatNumber}` : "", seller.contactEmail, seller.contactPhone], L, half);
    const toEnd = block("Bill to", [bill.name, ...(bill.address || []), bill.contactName, bill.email], L + half + 24, half);
    y = Math.max(fromEnd, toEnd) + 18;

    doc.moveTo(L, y).lineTo(L + W, y).lineWidth(0.7).strokeColor(TONE.line).stroke(); y += 12;
    const cols = invoice.status === "PAID" ? [["Invoice date", day(invoice.issuedAt)], ["Paid", invoice.paidAt ? day(invoice.paidAt) : "-"], ["Invoice number", invoice.invoiceNumber]] : [["Invoice date", day(invoice.issuedAt)], ["Due", day(invoice.dueAt)], ["Payment reference", invoice.invoiceNumber]];
    cols.forEach(([k, v], i) => { const x = L + (W / 3) * i; doc.font(R).fontSize(8.5).fillColor(TONE.faint).text(k.toUpperCase(), x, y, { characterSpacing: 0.6 }); doc.font(M).fontSize(11).fillColor(TONE.ink).text(v, x, y + 13); });
    y += 44;

    doc.rect(L, y, W, 24).fill(TONE.pale);
    doc.font(M).fontSize(9).fillColor(TONE.artDark).text("DESCRIPTION", L + 12, y + 8, { characterSpacing: 0.6 }).text("AMOUNT", L, y + 8, { width: W - 12, align: "right", characterSpacing: 0.6 });
    y += 36;
    const branchCents = Number(invoice.branchAddonCents || 0);
    const payrollCents = Number(invoice.payrollAddonCents || 0);
    doc.font(M).fontSize(11.5).fillColor(TONE.ink).text(invoice.planLabel, L + 12, y, { width: W - 150 });
    doc.font(M).fontSize(11.5).text(rand(invoice.amountCents - branchCents - payrollCents), L, y, { width: W - 12, align: "right" });
    doc.font(R).fontSize(10).fillColor(TONE.muted).text(invoice.kind === "MESSAGE_PACK" ? "WhatsApp and SMS messages · used after the plan's monthly messages · they do not expire" : `${day(invoice.periodStart)} to ${day(invoice.periodEnd)}`, L + 12, y + 17, { width: W - 150 });
    y += 46;
    if (branchCents > 0) {
      const n = Number(invoice.extraBranches || 0);
      doc.font(M).fontSize(11.5).fillColor(TONE.ink).text(`${n} extra branch${n === 1 ? "" : "es"}`, L + 12, y, { width: W - 150 });
      doc.font(M).fontSize(11.5).text(rand(branchCents), L, y, { width: W - 12, align: "right" });
      doc.font(R).fontSize(10).fillColor(TONE.muted).text(`Beyond the branches your plan includes · ${rand(branchCents / Math.max(n, 1))} each`, L + 12, y + 17, { width: W - 150 });
      y += 46;
    }
    if (payrollCents > 0) {
      const n = Number(invoice.extraPayrollStaff || 0);
      doc.font(M).fontSize(11.5).fillColor(TONE.ink).text(`${n} extra payroll employee${n === 1 ? "" : "s"}`, L + 12, y, { width: W - 150 });
      doc.font(M).fontSize(11.5).text(rand(payrollCents), L, y, { width: W - 12, align: "right" });
      doc.font(R).fontSize(10).fillColor(TONE.muted).text(`Beyond the payroll staff your plan includes · ${rand(payrollCents / Math.max(n, 1))} each`, L + 12, y + 17, { width: W - 150 });
      y += 46;
    }
    doc.moveTo(L, y).lineTo(L + W, y).strokeColor(TONE.line).stroke(); y += 12;
    const total = (label, value, strong) => { doc.font(strong ? M : R).fontSize(strong ? 13 : 10.5).fillColor(strong ? TONE.ink : TONE.muted).text(label, L + W - 260, y, { width: 140 }).text(value, L, y, { width: W - 12, align: "right" }); y += strong ? 24 : 18; };
    if (taxInvoice) { total("Excluding VAT", rand(invoice.amountCents - invoice.vatCents)); total("VAT at 15%", rand(invoice.vatCents)); }
    total(invoice.status === "PAID" ? "Total paid" : "Total due", rand(invoice.amountCents), true);

    y += 14;
    const byCard = invoice.status === "PAID" && invoice.paidMethod === "CARD";
    const bank = byCard ? [["Paid on", invoice.paidAt ? day(invoice.paidAt) : ""], ["Paid by", "Card, through Paystack"], ["Payment reference", invoice.paidReference]].filter(([, v]) => text(v)) : [["Bank", seller.bankName], ["Account holder", seller.bankAccountHolder], ["Account number", seller.bankAccountNumber], ["Branch code", seller.bankBranchCode], ["Account type", seller.bankAccountType], ["Reference", invoice.invoiceNumber]].filter(([, v]) => text(v));
    const boxH = 46 + bank.length * 17;
    doc.roundedRect(L, y, W, boxH, 12).fill(TONE.pale);
    doc.font(M).fontSize(11.5).fillColor(TONE.ink).text(invoice.status === "PAID" ? "Paid, thank you" : "How to pay by EFT", L + 16, y + 14);
    let by = y + 36;
    bank.forEach(([k, v]) => { doc.font(R).fontSize(10).fillColor(TONE.muted).text(k, L + 16, by, { width: 130 }); doc.font(M).fontSize(10.5).fillColor(TONE.ink).text(String(v), L + 150, by, { width: W - 170 }); by += 17; });
    y += boxH + 14;
    const closing = invoice.status === "PAID"
      ? (byCard ? "This invoice is paid in full. Nothing more is due; please keep it for your records." : `Received ${invoice.paidAt ? day(invoice.paidAt) : ""}${invoice.paidReference ? ` · bank reference ${invoice.paidReference}` : ""}.`)
      : invoice.kind === "ADDON"
      ? `Please use ${invoice.invoiceNumber} as the payment reference so the payment is matched to your church. Purchase stays on while Churpay confirms the money, usually within one working day.`
      : invoice.kind === "MESSAGE_PACK"
      ? `Please use ${invoice.invoiceNumber} as the payment reference so the payment is matched to your church. The messages are added as soon as Churpay confirms the money has arrived, usually within one working day. You can also pay by card in the portal under Admin, Messaging.`
      : `Please use ${invoice.invoiceNumber} as the payment reference so the payment is matched to your church. Your plan is extended as soon as Churpay confirms the money has arrived, usually within one working day. You can also pay by card in the portal under Admin, Subscription.`;
    doc.font(R).fontSize(9.5).fillColor(TONE.muted).text(closing, L, y, { width: W, lineGap: 2 });

    doc.font(R).fontSize(8.5).fillColor(TONE.faint).text(`${seller.legalName || "Churpay"} · churpay.com${seller.contactEmail ? ` · ${seller.contactEmail}` : ""}`, L, doc.page.height - 70, { width: W, align: "center" });
    doc.end();
  });
}
