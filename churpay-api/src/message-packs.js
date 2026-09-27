// Extra WhatsApp/SMS messages a church buys when its plan's monthly messages run out (founder 2026-09-24), and the
// emails that warn a church's admins before they run out. Packs are paid at once: by card through Paystack (to
// Churpay's own account, never the church's) or by an EFT invoice the owner marks paid. Bought messages never expire.
import crypto from "node:crypto";
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { createNotification } from "./notifications.js";
import { messagingCapFor } from "./messaging-cap.js";
import { MESSAGE_PACKS, messagePack } from "./messaging-pricing.js";

export const MESSAGE_PACK_REFERENCE_PREFIX = "CPMSG-";

function fail(message, code, status = 400) {
  return Object.assign(new Error(message), { code, status });
}

const rand = (cents) => `R${(Math.round(Number(cents)) / 100).toFixed(2).replace(/\.00$/, "").replace(/\B(?=(\d{3})+(?!\d))/g, " ")}`;

function portalBase() {
  return String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
}

export function messagingPortalUrl() {
  return `${portalBase()}/admin/beta.html#admin/messaging`;
}

/** The 1st of next month in South Africa, when the plan's messages come back. */
export function nextMessagingReset(now = new Date()) {
  const sa = new Date(now.getTime() + 2 * 3600000);
  const first = new Date(Date.UTC(sa.getUTCFullYear(), sa.getUTCMonth() + 1, 1));
  return new Intl.DateTimeFormat("en-ZA", { day: "numeric", month: "long", timeZone: "UTC" }).format(first);
}

export function messagePackCatalog() {
  return Object.values(MESSAGE_PACKS).map((p) => ({ code: p.code, units: p.units, priceCents: p.priceCents, label: p.label, priceLabel: rand(p.priceCents) }));
}

function shapeTopup(row) {
  if (!row) return null;
  return {
    id: row.id,
    packCode: row.pack_code,
    label: messagePack(row.pack_code)?.label || `${row.units} extra messages`,
    units: Number(row.units),
    amountCents: Number(row.amount_cents),
    status: row.status,
    method: row.method,
    reference: row.reference,
    invoiceId: row.invoice_id || null,
    checkoutUrl: row.status === "PENDING" ? row.checkout_url || null : null,
    paidAt: row.paid_at,
    createdAt: row.created_at,
  };
}

export async function listMessageTopups(churchId, { limit = 20 } = {}) {
  const rows = await db.manyOrNone(
    `select * from church_message_topups where church_id = $1 order by created_at desc limit $2`,
    [churchId, Math.min(Math.max(Math.trunc(Number(limit) || 20), 1), 100)]
  );
  return rows.map(shapeTopup);
}

/**
 * Card: a Paystack checkout to Churpay's own account. `paystack(path, opts)` is the gateway's API caller, passed in
 * so this module does not import the gateway (the gateway's webhook calls back into here).
 */
export async function createCardTopup({ churchId, packCode, payerEmail, payerName = null, actorId = null, paystack }) {
  const pack = messagePack(packCode);
  if (!pack) throw fail("Choose a message pack.", "MESSAGE_PACK_REQUIRED");
  const email = String(payerEmail || process.env.PAYSTACK_DEFAULT_CUSTOMER_EMAIL || "").trim();
  if (!email) throw fail("Add an email address to your account first: Paystack sends the card receipt there.", "PAYER_EMAIL_REQUIRED");
  const reference = `${MESSAGE_PACK_REFERENCE_PREFIX}${Date.now().toString(36).toUpperCase()}-${crypto.randomBytes(3).toString("hex").toUpperCase()}`;
  const row = await db.one(
    `insert into church_message_topups (church_id, pack_code, units, amount_cents, method, reference, created_by)
     values ($1,$2,$3,$4,'CARD',$5,$6) returning *`,
    [churchId, pack.code, pack.units, pack.priceCents, reference, actorId]
  );
  try {
    const init = await paystack("/transaction/initialize", {
      method: "POST",
      body: {
        email,
        amount: pack.priceCents,
        currency: "ZAR",
        reference,
        callback_url: `${portalBase()}/admin/beta.html?msgpack=${encodeURIComponent(reference)}#admin/messaging`,
        metadata: {
          kind: "MESSAGE_PACK",
          churchId,
          topupId: row.id,
          packCode: pack.code,
          custom_fields: [{ display_name: "For", variable_name: "for", value: `${pack.label} · ${payerName || "church admin"}` }],
        },
      },
    });
    const checkoutUrl = String(init?.data?.authorization_url || "").trim();
    if (!checkoutUrl) throw new Error("Paystack did not return a checkout link.");
    const saved = await db.one(`update church_message_topups set checkout_url = $2, updated_at = now() where id = $1 returning *`, [row.id, checkoutUrl]);
    return shapeTopup(saved);
  } catch (err) {
    await db.none(`update church_message_topups set status = 'FAILED', updated_at = now() where id = $1`, [row.id]);
    throw fail(err?.message || "Could not open the card checkout.", "MESSAGE_PACK_CHECKOUT_FAILED", 502);
  }
}

/* Paying with the card already on the Churpay subscription (founder 2026-09-27: "without adding the card again").
   The subscription's reusable Paystack authorization lives on Churpay's own account, the same account packs are paid
   into, so it can be charged directly. The portal only ever sees the brand, last four digits and expiry. */
const cardCache = new Map(); // churchId -> { at, card }
const CARD_CACHE_MS = 10 * 60 * 1000;

export async function subscriptionCard(churchId, { paystack, fresh = false } = {}) {
  const hit = cardCache.get(churchId);
  if (!fresh && hit && Date.now() - hit.at < CARD_CACHE_MS) return hit.card;
  const sub = await db.oneOrNone(
    `select provider_subscription_id from church_subscriptions
      where church_id = $1 and lower(coalesce(provider, '')) = 'paystack' and coalesce(provider_subscription_id, '') <> ''
      order by updated_at desc nulls last limit 1`,
    [churchId]
  );
  let card = null;
  if (sub?.provider_subscription_id) {
    const res = await paystack(`/subscription/${encodeURIComponent(sub.provider_subscription_id)}`);
    const a = res?.data?.authorization || {};
    const email = String(res?.data?.customer?.email || "").trim();
    if (a.authorization_code && a.reusable !== false && email) {
      const brand = String(a.brand || a.card_type || "card").trim();
      card = {
        authorizationCode: a.authorization_code,
        email,
        brand: brand.charAt(0).toUpperCase() + brand.slice(1).toLowerCase(),
        last4: String(a.last4 || "").slice(-4),
        exp: a.exp_month && a.exp_year ? `${String(a.exp_month).padStart(2, "0")}/${String(a.exp_year).slice(-2)}` : "",
      };
    }
  }
  cardCache.set(churchId, { at: Date.now(), card });
  return card;
}

/** What the portal may know about the saved card. */
export function publicSubscriptionCard(card) {
  return card ? { brand: card.brand, last4: card.last4, exp: card.exp } : null;
}

export async function chargeSavedCardTopup({ churchId, packCode, actorId = null, paystack }) {
  const pack = messagePack(packCode);
  if (!pack) throw fail("Choose a message pack.", "MESSAGE_PACK_REQUIRED");
  const card = await subscriptionCard(churchId, { paystack, fresh: true });
  if (!card) throw fail("There is no card on your Churpay subscription to use. Choose Pay by card instead.", "NO_SAVED_CARD", 409);
  const reference = `${MESSAGE_PACK_REFERENCE_PREFIX}${Date.now().toString(36).toUpperCase()}-${crypto.randomBytes(3).toString("hex").toUpperCase()}`;
  const row = await db.one(
    `insert into church_message_topups (church_id, pack_code, units, amount_cents, method, reference, created_by)
     values ($1,$2,$3,$4,'CARD',$5,$6) returning *`,
    [churchId, pack.code, pack.units, pack.priceCents, reference, actorId]
  );
  let data;
  try {
    const res = await paystack("/transaction/charge_authorization", {
      method: "POST",
      body: {
        email: card.email,
        amount: pack.priceCents,
        currency: "ZAR",
        authorization_code: card.authorizationCode,
        reference,
        metadata: { kind: "MESSAGE_PACK", churchId, topupId: row.id, packCode: pack.code, savedCard: true },
      },
    });
    data = res?.data || {};
  } catch (err) {
    await db.none(`update church_message_topups set status = 'FAILED', updated_at = now() where id = $1`, [row.id]);
    throw fail(`The card could not be charged${err?.message ? ": " + err.message : ""}. Choose Pay by card instead.`, "SAVED_CARD_FAILED", 502);
  }
  const status = String(data.status || "").toLowerCase();
  if (status === "success") {
    const done = await markTopupPaid({ topupId: row.id, amountCents: data.amount, providerPaymentId: data.id, paidAt: data.paid_at || data.transaction_date || null });
    return { status: "PAID", card: publicSubscriptionCard(card), ...done };
  }
  if (["failed", "abandoned", "reversed"].includes(status)) {
    await db.none(`update church_message_topups set status = 'FAILED', updated_at = now() where id = $1`, [row.id]);
    throw fail(`${card.brand} ending ${card.last4} was declined${data.gateway_response ? " (" + data.gateway_response + ")" : ""}. Choose Pay by card instead.`, "SAVED_CARD_DECLINED", 402);
  }
  // pending or a bank check: Paystack's webhook finishes it (same CPMSG- reference as a checkout)
  return { status: "PENDING", card: publicSubscriptionCard(card), topup: shapeTopup(row) };
}

/** Money arrived for a pack: add the messages (once), and tell the admins. Returns the topup. */
export async function markTopupPaid({ topupId = null, reference = null, amountCents = null, providerPaymentId = null, paidAt = null } = {}) {
  const row = await db.oneOrNone(
    `select * from church_message_topups where ($1::uuid is not null and id = $1::uuid) or ($2::text is not null and reference = $2::text) limit 1`,
    [topupId, reference]
  );
  if (!row) throw fail("Message pack not found.", "MESSAGE_PACK_NOT_FOUND", 404);
  if (row.status === "PAID") return { topup: shapeTopup(row), alreadyPaid: true };
  if (amountCents != null && Math.round(Number(amountCents)) < Number(row.amount_cents)) {
    throw fail("The amount paid is less than the pack price.", "MESSAGE_PACK_SHORT_PAYMENT", 409);
  }
  const paid = await db.oneOrNone(
    `update church_message_topups
        set status = 'PAID', paid_at = coalesce($2::timestamptz, now()), provider_payment_id = coalesce($3, provider_payment_id), updated_at = now()
      where id = $1 and status <> 'PAID' returning *`,
    [row.id, paidAt, providerPaymentId ? String(providerPaymentId).slice(0, 120) : null]
  );
  if (!paid) return { topup: shapeTopup(row), alreadyPaid: true };
  await notifyMessagingAdmins(paid.church_id, "PACK_ADDED", { pack: paid }).catch((err) =>
    console.error("[message-packs] pack added notice failed", err?.message || err)
  );
  return { topup: shapeTopup(paid), alreadyPaid: false };
}

/** A signed Paystack webhook for a CPMSG- reference (called from the gateway before any giving logic). */
export async function applyPaystackMessagePackEvent({ eventName = "", data = {} } = {}) {
  const reference = String(data?.reference || "").trim();
  const status = String(data?.status || "").toLowerCase();
  if (eventName === "charge.success" || status === "success") {
    const result = await markTopupPaid({ reference, amountCents: data?.amount, providerPaymentId: data?.id, paidAt: data?.paid_at || data?.paidAt || null });
    return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: result.alreadyPaid ? "message_pack_already_paid" : "message_pack_paid", reference };
  }
  if (["failed", "abandoned", "reversed"].includes(status)) {
    await db.none(`update church_message_topups set status = 'FAILED', updated_at = now() where reference = $1 and status = 'PENDING'`, [reference]);
  }
  return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "message_pack_event", reference, eventName };
}

/** Coming back from Paystack: ask Paystack what happened (the webhook may not have arrived yet). */
export async function verifyCardTopup({ churchId, reference, paystack }) {
  const row = await db.oneOrNone(`select * from church_message_topups where church_id = $1 and reference = $2`, [churchId, String(reference || "").trim()]);
  if (!row) throw fail("Message pack not found.", "MESSAGE_PACK_NOT_FOUND", 404);
  if (row.status === "PAID") return { topup: shapeTopup(row), paid: true };
  const result = await paystack(`/transaction/verify/${encodeURIComponent(row.reference)}`);
  const data = result?.data || {};
  if (String(data.status || "").toLowerCase() === "success") {
    const done = await markTopupPaid({ topupId: row.id, amountCents: data.amount, providerPaymentId: data.id, paidAt: data.paid_at || null });
    return { topup: done.topup, paid: true };
  }
  return { topup: shapeTopup(row), paid: false, providerStatus: data.status || null };
}

// ── Warning the church before its messages run out ──────────────────────────────────────────────────────────────

async function messagingAdmins(churchId) {
  const people = await db.manyOrNone(
    `select m.id, lower(m.email) as email, m.full_name as name from members m
      where m.church_id = $1 and lower(coalesce(m.role, '')) = 'admin' and m.deleted_at is null
        and coalesce(m.account_type, 'PERSONAL') <> 'DEVICE'
      order by m.created_at limit 25`,
    [churchId]
  );
  const contact = await db.oneOrNone(`select name, lower(contact_email) as email, contact_name from churches where id = $1`, [churchId]);
  const seen = new Set();
  const emails = [...people, contact?.email ? { id: null, email: contact.email, name: contact.contact_name } : null]
    .filter((p) => p && p.email && p.email.includes("@") && !seen.has(p.email) && seen.add(p.email));
  return { church: contact?.name || "Your church", memberIds: people.map((p) => p.id), emails };
}

function alertCopy(kind, { church, state, pack }) {
  const reset = nextMessagingReset();
  const always = "Giving receipts, event tickets, check-in and child pickup messages always go.";
  switch (kind) {
    case "PLAN_NEAR":
      return {
        subject: `${church}: WhatsApp and SMS messages nearly used`,
        headline: "Your messages are nearly used",
        intro: `${church} has used ${state.used} of this month's ${state.allowance} WhatsApp and SMS messages, so ${state.remaining} are left until they come back on ${reset}. When they run out, WhatsApp and SMS pause and members get app notifications instead. You can buy extra messages now so nothing pauses.`,
        pill: "NEARLY USED",
        notes: [always],
      };
    case "PLAN_USED_CREDITS":
      return {
        subject: `${church}: now using your bought messages`,
        headline: "This month's plan messages are used",
        intro: `${church} has used this month's ${state.allowance} WhatsApp and SMS messages from its plan. Messages now come from the extra messages you bought: ${state.credits} left. The plan's messages come back on ${reset}.`,
        pill: "USING EXTRA",
        notes: [always],
      };
    case "CREDITS_LOW":
      return {
        subject: `${church}: extra messages nearly used`,
        headline: "Your extra messages are nearly used",
        intro: `${church} has ${state.credits} bought WhatsApp and SMS messages left, and this month's plan messages are already used. Buy more now so WhatsApp and SMS do not pause before ${reset}.`,
        pill: "NEARLY USED",
        notes: [always],
      };
    case "PAUSED":
      return {
        subject: `${church}: WhatsApp and SMS are paused`,
        headline: "WhatsApp and SMS are paused",
        intro: `${church} has used all of this month's WhatsApp and SMS messages. Until ${reset}, members get app notifications instead of WhatsApp and SMS. Buy extra messages to start sending again straight away.`,
        pill: "PAUSED",
        notes: [always],
      };
    case "PACK_ADDED":
      return {
        subject: `${church}: ${pack.units} extra messages added`,
        headline: "Extra messages added",
        intro: `${pack.units} extra WhatsApp and SMS messages were added for ${church} (${rand(pack.amount_cents)}, paid ${pack.method === "EFT" ? "by EFT" : "by card"}). They are used once the plan's messages for the month are gone, and they never expire.`,
        pill: "PAID",
        notes: [`Reference ${pack.reference}`],
      };
    default:
      return null;
  }
}

/** Email every admin (and the church's contact email) and put the same note in their app. */
export async function notifyMessagingAdmins(churchId, kind, extra = {}) {
  const state = extra.state || (kind === "PACK_ADDED" ? null : await messagingCapFor(churchId));
  const { church, memberIds, emails } = await messagingAdmins(churchId);
  const copy = alertCopy(kind, { church, state, pack: extra.pack });
  if (!copy) return { sent: 0 };
  const stamp = new Date().toISOString().slice(0, 10);
  await Promise.allSettled(
    memberIds.map((memberId) =>
      createNotification({ churchId, memberId, type: "MESSAGING_ALLOWANCE", title: copy.headline, body: copy.intro, data: { kind }, sendPush: true, sendWhatsApp: false })
    )
  );
  let sent = 0;
  for (const person of emails) {
    const message = buildBrandedInfoEmail({
      subject: copy.subject,
      recipientName: person.name || "Church admin",
      headline: copy.headline,
      intro: copy.intro,
      statusPill: copy.pill,
      details: state
        ? [["This month", `${state.used} of ${state.allowance} plan messages used`], ["Extra messages left", String(state.credits)], ["Plan messages come back", nextMessagingReset()]]
        : [["Added", `${extra.pack.units} messages`], ["Paid", rand(extra.pack.amount_cents)]],
      notes: copy.notes,
      actionLabel: kind === "PACK_ADDED" ? "Open messaging" : "Buy more messages",
      actionUrl: messagingPortalUrl(),
    });
    try {
      await sendEmail({ to: person.email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `messaging:${kind}:${churchId}:${extra.pack?.id || stamp}:${person.email}` });
      sent += 1;
    } catch (err) {
      console.error("[message-packs] alert email failed", kind, err?.message || err);
    }
  }
  return { sent };
}

/**
 * After each counted message: warn once per month when the plan's messages are 80% used (and nothing is bought),
 * once when they are used, once per pack when bought messages are nearly used, and when everything is used.
 */
export async function checkMessagingAlerts(churchId, periodMonth) {
  const state = await messagingCapFor(churchId);
  if (!state.allowance) return null;
  const once = async (threshold) => {
    const res = await db.result(
      `insert into church_message_threshold_alerts (church_id, period_month, threshold_pct, alerted_at) values ($1,$2,$3,now()) on conflict do nothing`,
      [churchId, periodMonth, threshold]
    );
    return res.rowCount > 0;
  };
  if (state.used < state.allowance) {
    if (state.used >= Math.ceil(state.allowance * 0.8) && state.credits <= 0 && (await once(80))) {
      return notifyMessagingAdmins(churchId, "PLAN_NEAR", { state });
    }
    return null;
  }
  if (await once(100)) return notifyMessagingAdmins(churchId, state.credits > 0 ? "PLAN_USED_CREDITS" : "PAUSED", { state });
  const pack = await db.oneOrNone(
    `select * from church_message_topups where church_id = $1 and status = 'PAID' order by paid_at desc nulls last limit 1`,
    [churchId]
  ).catch(() => null);
  if (!pack) return null;
  if (state.credits > 0 && state.credits <= Math.max(10, Math.ceil(Number(pack.units) * 0.2)) && !pack.low_alerted_at) {
    const claimed = await db.result(`update church_message_topups set low_alerted_at = now() where id = $1 and low_alerted_at is null`, [pack.id]);
    if (claimed.rowCount) return notifyMessagingAdmins(churchId, "CREDITS_LOW", { state });
  }
  if (state.credits <= 0 && !pack.empty_alerted_at) {
    const claimed = await db.result(`update church_message_topups set empty_alerted_at = now() where id = $1 and empty_alerted_at is null`, [pack.id]);
    if (claimed.rowCount) return notifyMessagingAdmins(churchId, "PAUSED", { state });
  }
  return null;
}
