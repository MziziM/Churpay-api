// Purchase add-on billing (founder 2026-10-27: "add it as add on but allow free trial for a month").
// Growth: one free month the church starts itself, then R199 a month or R1 990 a year on a Churpay invoice (kind
// ADDON) that renews before the paid time runs out. Church+ has Purchase included and is never billed for it.
import crypto from "node:crypto";
import { db } from "./db.js";
import { PURCHASE_ADDON } from "./purchase-rules.js";
import { issueAddonInvoice, sendSubscriptionInvoiceEmail } from "./subscription-invoices.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const DAY = 86400000;
const GRACE_DAYS = 14; // an unpaid add-on invoice keeps Purchase open this long past its due date
export const ADDON_PLAN_CODES = Object.freeze({ MONTHLY: "PURCHASE_MONTHLY", ANNUAL: "PURCHASE_ANNUAL" });
const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const day = (d) => new Date(d).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });

function addPeriod(from, billing) {
  const d = new Date(from);
  if (billing === "ANNUAL") d.setFullYear(d.getFullYear() + 1);
  else d.setMonth(d.getMonth() + 1);
  return d;
}

/** Start the free month. Once per church. */
export async function startPurchaseTrial(churchId, memberId) {
  const now = new Date();
  const ends = addPeriod(now, "MONTHLY");
  const row = await db.oneOrNone(
    `insert into church_addons (church_id, code, status, billing, trial_started_at, trial_ends_at, requested_by, updated_at)
     values ($1, 'PURCHASE', 'TRIAL', 'MONTHLY', $2, $3, $4, now())
     on conflict (church_id, code) do update set status='TRIAL', trial_started_at=excluded.trial_started_at, trial_ends_at=excluded.trial_ends_at,
       requested_by=excluded.requested_by, updated_at=now()
       where church_addons.trial_started_at is null and church_addons.status <> 'ACTIVE'
     returning trial_ends_at`,
    [churchId, now, ends, memberId]
  );
  if (!row) throw fail(409, "Your church has already had its free month of Purchase.", "TRIAL_USED");
  return { trialEndsAt: row.trial_ends_at };
}

/**
 * Keep Purchase: the first invoice covers the period starting when the free month (or today) ends, and Purchase stays
 * open until that invoice is GRACE_DAYS past due.
 */
export async function keepPurchase(churchId, { billing = "MONTHLY", memberId = null, emailInvoice = true } = {}) {
  const plan = billing === "ANNUAL" ? "ANNUAL" : "MONTHLY";
  const addon = await db.oneOrNone("select * from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  const now = new Date();
  // a renewal starts where the paid time ends; the first invoice where the free month (or today) ends
  const start = addon?.paid_until ? new Date(addon.paid_until) : new Date(Math.max(now.getTime(), new Date(addon?.trial_ends_at || 0).getTime()));
  const end = addPeriod(start, plan);
  const { invoice, reused } = await issueAddonInvoice({
    churchId,
    planCode: ADDON_PLAN_CODES[plan],
    amountCents: plan === "ANNUAL" ? PURCHASE_ADDON.annualCents : PURCHASE_ADDON.monthlyCents,
    periodStart: start,
    periodEnd: end,
    actor: memberId ? `church member ${memberId}` : "church",
  });
  const grace = new Date(Math.max(new Date(invoice.dueAt).getTime(), start.getTime()) + GRACE_DAYS * DAY);
  await db.none(
    `insert into church_addons (church_id, code, status, billing, grace_until, requested_at, requested_by, updated_at)
     values ($1,'PURCHASE','ACTIVE',$2,$3,now(),$4,now())
     on conflict (church_id, code) do update set status='ACTIVE', billing=excluded.billing, grace_until=greatest(coalesce(church_addons.grace_until, excluded.grace_until), excluded.grace_until),
       requested_at=now(), requested_by=excluded.requested_by, ended_at=null, stopped_at=null, stopped_by=null, stop_reason=null, updated_at=now()`,
    [churchId, plan, grace, memberId]
  );
  if (!reused && emailInvoice) await sendSubscriptionInvoiceEmail({ invoiceId: invoice.id, actor: "Purchase add-on" }).catch((e) => console.error("[purchase-billing] invoice email failed", e?.message || e));
  return { invoice, reused };
}

/** Called when an ADDON invoice is paid (EFT marked by the owner): Purchase is paid up to the invoice's period end. */
export async function applyAddonInvoicePaid(invoiceRow, client = db) {
  const billing = invoiceRow.plan_code === ADDON_PLAN_CODES.ANNUAL ? "ANNUAL" : "MONTHLY";
  await client.none(
    `insert into church_addons (church_id, code, status, billing, paid_until, started_at, updated_at) values ($1,'PURCHASE','ACTIVE',$2,$3,now(),now())
     on conflict (church_id, code) do update set status='ACTIVE', billing=excluded.billing,
       paid_until=greatest(coalesce(church_addons.paid_until, excluded.paid_until), excluded.paid_until), grace_until=null,
       started_at=coalesce(church_addons.started_at, now()), ended_at=null, stopped_at=null, stopped_by=null, stop_reason=null, updated_at=now()`,
    [invoiceRow.church_id, billing, invoiceRow.period_end]
  );
}

/** Whether a Growth church's add-on row keeps Purchase open right now, and why. */
export function addonState(addon, now = new Date()) {
  if (!addon) return { state: "ADDON_AVAILABLE", trialUsed: false };
  const t = now.getTime();
  const at = (v) => (v ? new Date(v).getTime() : 0);
  const trialUsed = !!addon.trial_started_at;
  const stopped = addon.stopped_at ? { stoppedAt: addon.stopped_at } : {};
  if (addon.status === "ACTIVE" && (addon.owner_granted || at(addon.paid_until) > t || (!addon.stopped_at && at(addon.grace_until) > t))) {
    return { state: "ADDON", billing: addon.billing, paidUntil: addon.paid_until, graceUntil: addon.paid_until && at(addon.paid_until) > t ? null : addon.grace_until, ownerGranted: !!addon.owner_granted, trialUsed, ...stopped };
  }
  if (addon.stopped_at) return { state: "STOPPED", stoppedAt: addon.stopped_at, paidUntil: addon.paid_until, trialUsed };
  if (addon.status === "TRIAL" && at(addon.trial_ends_at) > t) return { state: "TRIAL", trialEndsAt: addon.trial_ends_at, trialUsed: true };
  if (addon.status === "ACTIVE") return { state: "LAPSED", billing: addon.billing, trialUsed };
  if (trialUsed) return { state: "TRIAL_ENDED", trialEndsAt: addon.trial_ends_at, trialUsed: true };
  return { state: addon.status === "REQUESTED" ? "ADDON_REQUESTED" : "ADDON_AVAILABLE", trialUsed };
}

/**
 * Daily: the next invoice a week before paid time runs out, and a note five days before a free month ends.
 * Owner-granted add-ons are never billed here.
 */
export async function runPurchaseAddonJobs({ now = new Date(), paystack = null } = {}) {
  const out = { renewed: 0, trialReminders: 0, errors: 0 };
  const due = await db.any(
    `select a.church_id, a.billing, a.paid_until from church_addons a
      where a.code='PURCHASE' and a.status='ACTIVE' and not a.owner_granted and a.stopped_at is null and a.paid_until is not null and a.paid_until < $1::timestamptz + interval '7 days'
        and not exists (select 1 from church_subscription_invoices i where i.church_id=a.church_id and i.kind='ADDON' and i.status='ISSUED')`,
    [now]
  ).catch((e) => (e?.code === "42P01" || e?.code === "42703" ? [] : Promise.reject(e)));
  for (const a of due) {
    try {
      const card = await db.oneOrNone("select card_authorization from church_addons where church_id=$1 and code='PURCHASE'", [a.church_id]);
      const { invoice } = await keepPurchase(a.church_id, { billing: a.billing, emailInvoice: !card?.card_authorization });
      out.renewed += 1;
      if (card?.card_authorization && paystack) {
        const charged = await chargeSavedAddonCard({ churchId: a.church_id, invoiceId: invoice.id, paystack }).catch((e) => ({ status: "FAILED", error: e?.message }));
        if (charged.status === "PAID") out.charged = (out.charged || 0) + 1;
        // declined: the church gets the invoice to pay another way, inside its grace
        else if (charged.status !== "PENDING") await sendSubscriptionInvoiceEmail({ invoiceId: invoice.id, actor: "Purchase add-on" }).catch(() => {});
      }
    } catch (e) { out.errors += 1; console.error("[purchase-billing] renewal failed", a.church_id, e?.message || e); }
  }
  const ending = await db.any(
    `select a.church_id, a.trial_ends_at, c.name, c.contact_email,
            (select m.email from members m where m.church_id=a.church_id and lower(m.role)='admin' and coalesce(m.email,'')<>'' and m.deleted_at is null order by m.created_at limit 1) as admin_email
       from church_addons a join churches c on c.id=a.church_id
      where a.code='PURCHASE' and a.status='TRIAL' and a.trial_reminded_at is null and a.trial_ends_at between $1::timestamptz and $1::timestamptz + interval '5 days'`,
    [now]
  ).catch(() => []);
  for (const a of ending) {
    const to = a.admin_email || a.contact_email;
    try {
      if (to) {
        const mail = buildBrandedInfoEmail({
          subject: `Your free month of Purchase ends on ${day(a.trial_ends_at)}`,
          recipientName: "Church admin",
          headline: "Keep Purchase?",
          intro: `${a.name}'s free month of Purchase ends on ${day(a.trial_ends_at)}. To keep asking, quoting, approving and ordering on Churpay, keep it for R199 a month or R1 990 a year.`,
          statusPill: "Free month",
          details: [["Ends", day(a.trial_ends_at)], ["Then", "R199 a month, or R1 990 a year"]],
          notes: ["Keep it in the portal under Money › Purchase. If you do not, Purchase closes and everything you entered is kept."],
          actionLabel: "Open Purchase",
          actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/portal#giving/purchase`,
        });
        await sendEmail({ to, subject: mail.subject, html: mail.html, text: mail.text, idempotencyKey: `purchase-trial-ending-${a.church_id}` });
      }
      await db.none("update church_addons set trial_reminded_at=now() where church_id=$1 and code='PURCHASE'", [a.church_id]);
      out.trialReminders += 1;
    } catch (e) { out.errors += 1; console.error("[purchase-billing] trial reminder failed", a.church_id, e?.message || e); }
  }
  return out;
}

// ---- paying by card (founder 2026-10-27: "allow card payment") ----
// A Paystack checkout to Churpay's own account pays the open add-on invoice; the card is kept for renewals.
// `paystack(path, opts)` is the gateway's API caller, passed in (the gateway's webhook calls back into here).
export const ADDON_CARD_REFERENCE_PREFIX = "CPADD-";
const portalBase = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
const newReference = () => `${ADDON_CARD_REFERENCE_PREFIX}${Date.now().toString(36).toUpperCase()}-${crypto.randomBytes(3).toString("hex").toUpperCase()}`;

async function openAddonInvoice(churchId) {
  return db.oneOrNone("select * from church_subscription_invoices where church_id=$1 and kind='ADDON' and status='ISSUED' order by issued_at desc limit 1", [churchId]);
}

/** The card checkout for the open add-on invoice (made first when the church is keeping Purchase now). */
export async function payAddonByCard({ churchId, billing = null, payerEmail, payerName = null, actorId = null, paystack }) {
  let invoice = await openAddonInvoice(churchId);
  if (!invoice || (billing && invoice.plan_code !== ADDON_PLAN_CODES[billing === "ANNUAL" ? "ANNUAL" : "MONTHLY"])) {
    const kept = await keepPurchase(churchId, { billing: billing === "ANNUAL" ? "ANNUAL" : "MONTHLY", memberId: actorId, emailInvoice: false });
    invoice = await db.one("select * from church_subscription_invoices where id=$1", [kept.invoice.id]);
  }
  const email = String(payerEmail || process.env.PAYSTACK_DEFAULT_CUSTOMER_EMAIL || "").trim();
  if (!email) throw fail(422, "Add an email address to your account first: Paystack sends the card receipt there.", "PAYER_EMAIL_REQUIRED");
  const reference = newReference();
  await db.none(
    "insert into church_addon_card_payments (reference, church_id, invoice_id, amount_cents, created_by) values ($1,$2,$3,$4,$5)",
    [reference, churchId, invoice.id, invoice.amount_cents, actorId]
  );
  let init;
  try {
    init = await paystack("/transaction/initialize", {
      method: "POST",
      body: {
        email,
        amount: Number(invoice.amount_cents),
        currency: "ZAR",
        reference,
        channels: ["card"],
        // no #hash: Paystack adds ?trxref=…&reference=… to the end, which would land inside it (beta-purchase.js opens the page)
        callback_url: `${portalBase()}/admin/portal?addonpay=${encodeURIComponent(reference)}`,
        metadata: {
          kind: "PURCHASE_ADDON",
          churchId,
          invoiceId: invoice.id,
          custom_fields: [{ display_name: "For", variable_name: "for", value: `Purchase add-on ${invoice.invoice_number} · ${payerName || "church admin"}` }],
        },
      },
    });
  } catch (err) {
    await db.none("update church_addon_card_payments set status='FAILED' where reference=$1", [reference]);
    throw fail(502, err?.message || "Could not open the card checkout.", "ADDON_CHECKOUT_FAILED");
  }
  const checkoutUrl = String(init?.data?.authorization_url || "").trim();
  if (!checkoutUrl) throw fail(502, "Paystack did not return a checkout link.", "ADDON_CHECKOUT_FAILED");
  await db.none("update church_addon_card_payments set checkout_url=$2 where reference=$1", [reference, checkoutUrl]);
  return { checkoutUrl, reference, invoiceNumber: invoice.invoice_number, amountCents: Number(invoice.amount_cents) };
}

/** The money arrived for a CPADD- reference: the invoice is paid by card, Purchase is paid up, the card is kept. */
export async function markAddonCardPaid({ reference, amountCents = null, providerPaymentId = null, paidAt = null, authorization = null, customerEmail = null }) {
  const pay = await db.oneOrNone("select * from church_addon_card_payments where reference=$1", [String(reference || "").trim()]);
  if (!pay) throw fail(404, "That card payment was not found.", "ADDON_PAYMENT_NOT_FOUND");
  if (pay.status === "PAID") return { alreadyPaid: true };
  if (amountCents != null && Math.round(Number(amountCents)) < Number(pay.amount_cents)) throw fail(409, "The amount paid is less than the invoice.", "ADDON_SHORT_PAYMENT");
  const when = paidAt && Number.isFinite(new Date(paidAt).getTime()) ? new Date(paidAt) : new Date();
  const invoice = await db.tx(async (t) => {
    const claimed = await t.oneOrNone("update church_addon_card_payments set status='PAID', paid_at=$2, provider_payment_id=$3 where reference=$1 and status<>'PAID' returning *", [pay.reference, when, providerPaymentId ? String(providerPaymentId).slice(0, 120) : null]);
    if (!claimed) return null;
    const inv = await t.oneOrNone(
      `update church_subscription_invoices set status='PAID', paid_at=$2, paid_amount_cents=$3, paid_method='CARD', paid_reference=$4, paid_marked_by='Paystack card', updated_at=now()
        where id=$1 and status='ISSUED' returning *`,
      [pay.invoice_id, when, Math.round(Number(amountCents ?? pay.amount_cents)), pay.reference]
    );
    if (inv) await applyAddonInvoicePaid(inv, t);
    if (authorization?.authorization_code && authorization.reusable !== false) {
      await t.none(
        `update church_addons set card_authorization=$2, card_email=$3, card_brand=$4, card_last4=$5, card_exp=$6, updated_at=now() where church_id=$1 and code='PURCHASE'`,
        [pay.church_id, authorization.authorization_code, customerEmail || null, String(authorization.brand || authorization.card_type || "card").trim(), String(authorization.last4 || "").slice(-4) || null,
          authorization.exp_month && authorization.exp_year ? `${String(authorization.exp_month).padStart(2, "0")}/${String(authorization.exp_year).slice(-2)}` : null]
      );
    }
    return inv;
  });
  if (invoice) await sendSubscriptionInvoiceEmail({ invoiceId: invoice.id, actor: "Purchase add-on · card" }).catch((e) => console.error("[purchase-billing] paid invoice email failed", e?.message || e));
  return { alreadyPaid: !invoice, invoiceNumber: invoice?.invoice_number || null };
}

/** A signed Paystack webhook for a CPADD- reference (called from the gateway before any giving logic). */
export async function applyPaystackAddonEvent({ eventName = "", data = {} } = {}) {
  const reference = String(data?.reference || "").trim();
  const status = String(data?.status || "").toLowerCase();
  if (eventName === "charge.success" || status === "success") {
    const r = await markAddonCardPaid({ reference, amountCents: data?.amount, providerPaymentId: data?.id, paidAt: data?.paid_at || data?.paidAt || null, authorization: data?.authorization || null, customerEmail: data?.customer?.email || null });
    return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: r.alreadyPaid ? "purchase_addon_already_paid" : "purchase_addon_paid", reference };
  }
  if (["failed", "abandoned", "reversed"].includes(status)) await db.none("update church_addon_card_payments set status='FAILED' where reference=$1 and status='PENDING'", [reference]);
  return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "purchase_addon_event", reference, eventName };
}

/** Back from Paystack: ask Paystack what happened (the webhook may not have arrived yet). */
export async function verifyAddonCard({ churchId, reference, paystack }) {
  const pay = await db.oneOrNone("select * from church_addon_card_payments where church_id=$1 and reference=$2", [churchId, String(reference || "").trim()]);
  if (!pay) throw fail(404, "That card payment was not found.", "ADDON_PAYMENT_NOT_FOUND");
  if (pay.status === "PAID") return { paid: true };
  const data = (await paystack(`/transaction/verify/${encodeURIComponent(pay.reference)}`))?.data || {};
  if (String(data.status || "").toLowerCase() === "success") {
    await markAddonCardPaid({ reference: pay.reference, amountCents: data.amount, providerPaymentId: data.id, paidAt: data.paid_at || null, authorization: data.authorization || null, customerEmail: data.customer?.email || null });
    return { paid: true };
  }
  return { paid: false, providerStatus: data.status || null };
}

/** A renewal charged to the card kept from the last card payment. */
export async function chargeSavedAddonCard({ churchId, invoiceId, paystack }) {
  const a = await db.oneOrNone("select card_authorization, card_email, card_brand, card_last4 from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  if (!a?.card_authorization || !a.card_email) return { status: "NO_CARD" };
  const invoice = await db.one("select * from church_subscription_invoices where id=$1", [invoiceId]);
  const reference = newReference();
  await db.none("insert into church_addon_card_payments (reference, church_id, invoice_id, amount_cents, saved_card) values ($1,$2,$3,$4,true)", [reference, churchId, invoice.id, invoice.amount_cents]);
  let data;
  try {
    data = (await paystack("/transaction/charge_authorization", {
      method: "POST",
      body: { email: a.card_email, amount: Number(invoice.amount_cents), currency: "ZAR", authorization_code: a.card_authorization, reference, metadata: { kind: "PURCHASE_ADDON", churchId, invoiceId: invoice.id, savedCard: true } },
    }))?.data || {};
  } catch (err) {
    await db.none("update church_addon_card_payments set status='FAILED' where reference=$1", [reference]);
    return { status: "FAILED", error: err?.message || null };
  }
  const status = String(data.status || "").toLowerCase();
  if (status === "success") {
    await markAddonCardPaid({ reference, amountCents: data.amount, providerPaymentId: data.id, paidAt: data.paid_at || data.transaction_date || null, authorization: data.authorization || null, customerEmail: a.card_email });
    return { status: "PAID" };
  }
  if (["failed", "abandoned", "reversed"].includes(status)) {
    await db.none("update church_addon_card_payments set status='FAILED' where reference=$1", [reference]);
    return { status: "DECLINED", reason: data.gateway_response || null };
  }
  return { status: "PENDING" }; // the webhook finishes it
}

/**
 * The church stops Purchase (founder 2026-10-28). It keeps working to the end of the time already paid for; an open
 * add-on invoice is cancelled, nothing more is invoiced or charged, and the saved card is removed. A free month ends
 * now. Keeping Purchase again later clears the stop. Returns until when it still works (null: closed now).
 */
export async function stopPurchase(churchId, { memberId = null, reason = "" } = {}) {
  const a = await db.oneOrNone("select * from church_addons where church_id=$1 and code='PURCHASE'", [churchId]);
  if (!a || !["ACTIVE", "TRIAL"].includes(a.status) || a.stopped_at) throw fail(409, "Purchase is not running for your church.", "NOT_RUNNING");
  if (a.owner_granted) throw fail(409, "Churpay switched Purchase on for your church. Ask Churpay to switch it off.", "OWNER_GRANTED");
  const paidUntil = a.status === "ACTIVE" && a.paid_until && new Date(a.paid_until) > new Date() ? a.paid_until : null;
  const note = String(reason || "").trim().slice(0, 500) || null;
  const voided = await db.tx(async (t) => {
    const v = await t.any(
      `update church_subscription_invoices set status='VOID', voided_at=now(), void_reason='Purchase stopped by the church', updated_at=now()
        where church_id=$1 and kind='ADDON' and status='ISSUED' returning invoice_number`,
      [churchId]
    );
    await t.none("update church_addon_card_payments set status='FAILED' where church_id=$1 and status='PENDING'", [churchId]);
    await t.none(
      `update church_addons set stopped_at=now(), stopped_by=$2, stop_reason=$3, grace_until=null,
              card_authorization=null, card_email=null, card_brand=null, card_last4=null, card_exp=null,
              status=case when $4::timestamptz is null then 'ENDED' else status end, ended_at=case when $4::timestamptz is null then now() else ended_at end,
              trial_ends_at=case when status='TRIAL' then least(trial_ends_at, now()) else trial_ends_at end, updated_at=now()
        where church_id=$1 and code='PURCHASE'`,
      [churchId, memberId, note, paidUntil]
    );
    return v.map((r) => r.invoice_number);
  });
  const c = await db.oneOrNone("select name from churches where id=$1", [churchId]);
  const who = memberId ? await db.oneOrNone("select full_name from members where id=$1", [memberId]) : null;
  const words = paidUntil ? `It works until ${day(paidUntil)}, the end of the time already paid for.` : "It closed straight away.";
  await sendEmail({
    to: process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "support@churpay.com",
    subject: `Purchase stopped: ${c?.name || "a church"}`,
    text: `${c?.name || "A church"} stopped the Purchase add-on${who?.full_name ? ` (${who.full_name})` : ""}. ${words}${voided.length ? ` Cancelled invoice ${voided.join(", ")}.` : ""}${note ? ` Their reason: ${note}` : ""}`,
    html: `<p><b>${String(c?.name || "A church").replace(/</g, "&lt;")}</b> stopped the Purchase add-on${who?.full_name ? ` (${String(who.full_name).replace(/</g, "&lt;")})` : ""}.</p><p>${words}${voided.length ? ` Cancelled invoice ${voided.join(", ")}.` : ""}</p>${note ? `<p>Their reason: ${note.replace(/</g, "&lt;")}</p>` : ""}`,
    idempotencyKey: `purchase-stopped-${churchId}-${Date.now()}`,
  }).catch((e) => console.error("[purchase-billing] stop email failed", e?.message || e));
  return { worksUntil: paidUntil, voided };
}
