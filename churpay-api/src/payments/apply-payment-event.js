import crypto from "node:crypto";
import { acceptableSubscriptionAmountsCents } from "../branch-pricing.js";
import { db } from "../db.js";
import { createNotification } from "../notifications.js";
import { sendEmail } from "../email-delivery.js";
import { buildBrandedInfoEmail } from "../email-branding.js";
import { shouldTrackExternalDonorIntent, upsertChurchDonor } from "../church-donors.js";
import {
  applySubscriptionPaymentEvent,
  buildSubscriptionEventKey,
  churchSubscriptionPlanConfig,
  normalizeChurchSubscriptionPlanCode,
} from "../church-subscriptions.js";
import {
  buildEventTicketCode,
  buildEventTicketQrImageUrl,
  buildEventTicketShortUrl,
  buildEventTicketToken,
  buildEventTicketWebUrl,
  resolvePublicBaseUrl,
} from "../event-tickets.js";
import { buildGrowthSubscriptionConfirmationEmail } from "../subscription-email.js";
import { dispatchContactMessage, dispatchMessage } from "../messaging-router.js";
import {
  buildSuperAdminPaymentSuccessNotifications,
  sendPaymentSuccessNotification,
  sendPaymentFailedNotification,
  buildChurchGiftNotifications,
} from "../payment-notification-email.js";
import { createReceiptToken } from "../routes.receipts.js";
import { platformFeeFor, readPlatformFeeConfig } from "../platform-fees.js";

const DEFAULT_SUPERADMIN_CUT_PCT = 1.0;
const CHURPAY_GROWTH_SUBSCRIPTION_SOURCE = "CHURPAY_GROWTH_SUBSCRIPTION";
const CHURCH_EVENT_TICKET_SOURCE = "EVENT_TICKET";
const FORM_PAYMENT_SOURCE = "FORM_PAYMENT";
const CHURCH_EVENT_REGISTRATION_ACTIVE_STATUSES = new Set(["REGISTERED", "CHECKED_IN"]);
const CHURCH_EVENT_EXTERNAL_ACTIVE_STATUSES = new Set(["PENDING_PAYMENT", "REGISTERED", "CHECKED_IN"]);
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function normalize(value) {
  return String(value || "").trim();
}

function normalizeChurchEventSeatingMode(value) {
  const key = normalize(value || "GENERAL").toUpperCase();
  return key === "ASSIGNED" ? "ASSIGNED" : "GENERAL";
}

function normalizeChurchEventSeatSection(value) {
  return normalize(value).slice(0, 80) || "General";
}

function seatRowLabel(index) {
  let n = Math.max(0, Math.trunc(Number(index) || 0));
  let label = "";
  do {
    label = String.fromCharCode(65 + (n % 26)) + label;
    n = Math.floor(n / 26) - 1;
  } while (n >= 0);
  return label || "A";
}

async function assignChurchEventSeatTx(t, { churchId, eventRow, registrationKind, registrationId }) {
  if (normalizeChurchEventSeatingMode(eventRow?.seatingMode) !== "ASSIGNED" || eventRow?.seatingAutoAssign === false) return null;
  const safeChurchId = normalize(churchId || eventRow?.churchId);
  const eventId = normalize(eventRow?.id);
  const safeRegistrationId = normalize(registrationId);
  const kind = normalize(registrationKind).toUpperCase();
  if (!UUID_REGEX.test(safeChurchId) || !UUID_REGEX.test(eventId) || !UUID_REGEX.test(safeRegistrationId)) return null;
  if (kind !== "MEMBER" && kind !== "EXTERNAL") return null;

  const existing = await t.oneOrNone(
    `
    select seat_section as "seatSection", seat_row as "seatRow", seat_number as "seatNumber", seat_label as "seatLabel"
    from church_event_seat_assignments
    where ${kind === "MEMBER" ? "member_registration_id" : "external_registration_id"} = $1
    limit 1
    `,
    [safeRegistrationId]
  );
  if (existing?.seatLabel) return existing;

  const rows = Math.max(1, Math.min(200, Math.trunc(Number(eventRow?.seatingRows || 0))));
  const seatsPerRow = Math.max(1, Math.min(500, Math.trunc(Number(eventRow?.seatingSeatsPerRow || 0))));
  const totalSeats = rows * seatsPerRow;
  if (!Number.isFinite(totalSeats) || totalSeats <= 0) return null;
  const seatSection = normalizeChurchEventSeatSection(eventRow?.seatingSectionName);

  await t.none("select pg_advisory_xact_lock(hashtext($1))", [`church-event-seats:${eventId}`]);
  const occupiedRows = await t.manyOrNone(
    `
    select seat_row as "seatRow", seat_number as "seatNumber"
    from church_event_seat_assignments
    where event_id=$1 and seat_section=$2 and seat_row is not null and seat_number is not null
    `,
    [eventId, seatSection]
  );
  const occupied = new Set(occupiedRows.map((row) => `${row.seatRow}:${row.seatNumber}`));
  let assignment = null;
  for (let index = 0; index < totalSeats; index += 1) {
    const rowLabel = seatRowLabel(Math.floor(index / seatsPerRow));
    const seatNumber = (index % seatsPerRow) + 1;
    if (occupied.has(`${rowLabel}:${seatNumber}`)) continue;
    const seatLabel = `${seatSection} ${rowLabel}${seatNumber}`;
    assignment = await t.oneOrNone(
      `
      insert into church_event_seat_assignments (
        church_id, event_id, registration_kind, member_registration_id, external_registration_id,
        seat_section, seat_row, seat_number, seat_label
      )
      values ($1,$2,$3,$4,$5,$6,$7,$8,$9)
      on conflict do nothing
      returning seat_section as "seatSection", seat_row as "seatRow", seat_number as "seatNumber", seat_label as "seatLabel"
      `,
      [
        safeChurchId,
        eventId,
        kind,
        kind === "MEMBER" ? safeRegistrationId : null,
        kind === "EXTERNAL" ? safeRegistrationId : null,
        seatSection,
        rowLabel,
        seatNumber,
        seatLabel,
      ]
    );
    if (assignment?.seatLabel) break;
  }
  if (!assignment?.seatLabel) {
    throw Object.assign(new Error("Assigned seating is full for this event."), { statusCode: 409 });
  }

  await t.none(
    `
    update ${kind === "MEMBER" ? "church_event_registrations" : "church_event_external_registrations"}
    set seat_section=$2, seat_row=$3, seat_number=$4, seat_label=$5, updated_at=now()
    where id=$1
    `,
    [safeRegistrationId, assignment.seatSection, assignment.seatRow, assignment.seatNumber, assignment.seatLabel]
  );
  return assignment;
}

function escapeHtml(value) {
  return String(value == null ? "" : value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function toCurrencyNumber(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function moneyLabel(value) {
  return `R ${toCurrencyNumber(value).toFixed(2)}`;
}

function firstName(value) {
  const clean = normalize(value);
  return clean.split(/\s+/)[0] || "there";
}

function makeRecurringMpaymentId() {
  return "SUB-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

function extractPayfastToken(params) {
  const candidates = [
    params?.token,
    params?.subscription_id,
    params?.subscriptionId,
    params?.subscription_token,
  ];
  for (const value of candidates) {
    const token = normalize(value);
    if (token) return token;
  }
  return "";
}

function extractPaystackAuthorization(params) {
  const authorization = params?.authorization && typeof params.authorization === "object" ? params.authorization : {};
  const customer = params?.customer && typeof params.customer === "object" ? params.customer : {};
  const reusable = authorization?.reusable === true || String(authorization?.reusable || "").toLowerCase() === "true";
  return {
    authorizationCode: normalize(authorization.authorization_code || authorization.authorizationCode),
    email: normalize(customer.email || params?.customer_email || params?.email),
    signature: normalize(authorization.signature),
    cardType: normalize(authorization.card_type || authorization.cardType),
    brand: normalize(authorization.brand),
    last4: normalize(authorization.last4).replace(/\D/g, "").slice(-4),
    expMonth: normalize(authorization.exp_month || authorization.expMonth),
    expYear: normalize(authorization.exp_year || authorization.expYear),
    reusable,
  };
}

function extractPaystackSubscriptionCode(params) {
  const subscription = params?.subscription && typeof params.subscription === "object" ? params.subscription : {};
  const plan = params?.plan && typeof params.plan === "object" ? params.plan : {};
  return normalize(
    subscription.subscription_code ||
      subscription.subscriptionCode ||
      params?.subscription_code ||
      params?.subscriptionCode ||
      plan.subscription_code ||
      plan.subscriptionCode
  );
}

function isGrowthSubscriptionSource(value) {
  return normalize(value).toUpperCase() === CHURPAY_GROWTH_SUBSCRIPTION_SOURCE;
}

async function upsertGrowthSubscriptionPaymentIntentTx(
  t,
  {
    churchId,
    planCode,
    provider,
    providerRef,
    mPaymentId,
    amount,
    currency,
    payloadParams = {},
    event = {},
  }
) {
  const safeChurchId = normalize(churchId);
  if (!safeChurchId) return null;
  const reference = normalize(mPaymentId || event?.providerIntentRef || event?.providerEventId);
  if (!reference) return null;

  const plan = churchSubscriptionPlanConfig(planCode);
  const safeProvider = normalize(provider).toLowerCase() || "paystack";
  const safeCurrency = normalize(currency || payloadParams?.currency || plan.currency || "ZAR").toUpperCase() || "ZAR";
  const safeAmount = toCurrencyNumber(amount || Number(plan.priceCents || 0) / 100);
  const customer = payloadParams?.customer && typeof payloadParams.customer === "object" ? payloadParams.customer : {};
  const payerEmail = normalize(customer.email || payloadParams?.customer_email || payloadParams?.email || event?.metadata?.paystackMetadata?.customer_email);
  const payerName = normalize(
    [
      customer.first_name || customer.firstName,
      customer.last_name || customer.lastName,
    ].filter(Boolean).join(" ")
  ) || null;
  const occurredAtRaw = normalize(event?.occurredAt);
  const occurredAtMs = occurredAtRaw ? Date.parse(occurredAtRaw) : NaN;
  const occurredAt = Number.isFinite(occurredAtMs) ? new Date(occurredAtMs).toISOString() : null;
  const providerPaymentId = normalize(providerRef || payloadParams?.id || event?.providerRef) || null;
  const ledgerMetadata = {
    type: CHURPAY_GROWTH_SUBSCRIPTION_SOURCE,
    source: CHURPAY_GROWTH_SUBSCRIPTION_SOURCE,
    churchId: safeChurchId,
    planCode: plan.code,
    webhookSource: safeProvider,
    providerEventId: event?.providerEventId || null,
    paystackReference: reference,
    paystackTransactionId: providerPaymentId,
  };

  const existing = await t.oneOrNone(
    `
    select id
    from payment_intents
    where m_payment_id = $1
       or provider_intent_ref = $1
       or ($2 <> '' and provider_payment_id = $2)
    limit 1
    `,
    [reference, providerPaymentId || ""]
  );

  if (existing?.id) {
    return t.one(
      `
      update payment_intents
      set
        church_id = $2,
        amount = $3,
        amount_gross = $3,
        currency = $4,
        status = 'PAID',
        provider = $5,
        channel = coalesce(channel, 'subscription'),
        provider_payment_id = coalesce(nullif($6, ''), provider_payment_id),
        provider_intent_ref = coalesce(provider_intent_ref, $7),
        source = $8,
        notes = coalesce(notes, $9),
        payer_name = coalesce(payer_name, $10),
        payer_email = coalesce(payer_email, $11),
        payer_type = coalesce(payer_type, 'admin'),
        item_name = coalesce(item_name, $12),
        metadata = coalesce(metadata, '{}'::jsonb) || $13::jsonb,
        updated_at = now()
      where id = $1
      returning *
      `,
      [
        existing.id,
        safeChurchId,
        safeAmount,
        safeCurrency,
        safeProvider,
        providerPaymentId,
        reference,
        CHURPAY_GROWTH_SUBSCRIPTION_SOURCE,
        `ChurPay Growth subscription renewal (${plan.code})`,
        payerName,
        payerEmail || null,
        `ChurPay Growth Subscription (${plan.code})`,
        JSON.stringify(ledgerMetadata),
      ]
    );
  }

  return t.one(
    `
    insert into payment_intents (
      church_id, amount, currency, status, provider, channel,
      m_payment_id, provider_intent_ref, provider_payment_id, item_name,
      payer_name, payer_phone, payer_email, payer_type,
      platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross,
      superadmin_cut_amount, superadmin_cut_pct,
      source, notes, service_date, metadata, created_at, updated_at
    ) values (
      $1, $2, $3, 'PAID', $4, 'subscription',
      $5, $5, $6, $7,
      $8, null, $9, 'admin',
      0, 0, 0, $2,
      0, 0,
      $10, $11, coalesce($13::timestamptz, now())::date, $12::jsonb,
      coalesce($13::timestamptz, now()), now()
    )
    returning *
    `,
    [
      safeChurchId,
      safeAmount,
      safeCurrency,
      safeProvider,
      reference,
      providerPaymentId,
      `ChurPay Growth Subscription (${plan.code})`,
      payerName,
      payerEmail || null,
      CHURPAY_GROWTH_SUBSCRIPTION_SOURCE,
      `ChurPay Growth subscription renewal (${plan.code})`,
      JSON.stringify(ledgerMetadata),
      occurredAt,
    ]
  );
}

function readFeeConfig() {
  const platformFee = readPlatformFeeConfig();
  const superPct = Number(process.env.SUPERADMIN_CUT_PCT ?? DEFAULT_SUPERADMIN_CUT_PCT);
  return {
    ...platformFee,
    superPct: Number.isFinite(superPct) ? superPct : DEFAULT_SUPERADMIN_CUT_PCT,
  };
}

function toIntentStatus(normalizedStatus) {
  const status = normalize(normalizedStatus).toLowerCase();
  if (status === "paid") return "PAID";
  if (status === "failed") return "FAILED";
  if (status === "cancelled" || status === "canceled") return "CANCELLED";
  if (status === "refunded") return "REFUNDED";
  if (status === "created") return "CREATED";
  return "PENDING";
}

function normalizeOccurredAt(value) {
  const raw = normalize(value);
  const parsed = raw ? Date.parse(raw) : NaN;
  if (Number.isFinite(parsed)) return new Date(parsed);
  return new Date();
}

function payloadHash(value) {
  return crypto.createHash("sha256").update(JSON.stringify(value || {})).digest("hex");
}

function normalizeEmail(value) {
  const email = normalize(value).toLowerCase();
  if (!email) return "";
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ? email : "";
}

function normalizePhone(value) {
  return normalize(value).replace(/[^0-9]/g, "");
}

function parseJsonObject(value) {
  if (!value) return {};
  if (typeof value === "object" && !Array.isArray(value)) return value;
  if (typeof value !== "string") return {};
  try {
    const parsed = JSON.parse(value);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (_err) {
    return {};
  }
}

function parseEventTicketNote(value) {
  const parsed = parseJsonObject(value);
  const noteSource = normalize(parsed?.type).toUpperCase();
  const eventId = normalize(parsed?.eventId);
  const memberPk = normalize(parsed?.memberPk);
  const externalRegistrationId = normalize(parsed?.externalRegistrationId);
  const quantityRaw = Number(parsed?.quantity);
  const quantity = Number.isFinite(quantityRaw) && quantityRaw > 0 ? Math.max(1, Math.trunc(quantityRaw)) : 1;
  const unitPriceRaw = Number(parsed?.unitPrice);
  return {
    source: noteSource,
    eventId: UUID_REGEX.test(eventId) ? eventId : "",
    memberPk: UUID_REGEX.test(memberPk) ? memberPk : "",
    externalRegistrationId: UUID_REGEX.test(externalRegistrationId) ? externalRegistrationId : "",
    quantity,
    unitPrice: Number.isFinite(unitPriceRaw) ? toCurrencyNumber(unitPriceRaw) : null,
    payerName: normalize(parsed?.payerName),
    payerEmail: normalizeEmail(parsed?.payerEmail),
    payerPhone: normalizePhone(parsed?.payerPhone),
  };
}

function buildEventTicketProof({
  registrationKind,
  churchId,
  eventId,
  registrationId,
  memberPk = null,
  externalRegistrationId = null,
  status = "REGISTERED",
  checkedInAt = null,
  holderName = null,
  holderEmail = null,
  holderPhone = null,
  seatSection = null,
  seatRow = null,
  seatNumber = null,
  seatLabel = null,
  eventRow = null,
} = {}) {
  const kind = normalize(registrationKind).toUpperCase();
  if (kind !== "MEMBER" && kind !== "EXTERNAL") return null;
  const safeChurchId = normalize(churchId);
  const safeEventId = normalize(eventId);
  const safeRegistrationId = normalize(registrationId);
  if (!UUID_REGEX.test(safeChurchId) || !UUID_REGEX.test(safeEventId) || !UUID_REGEX.test(safeRegistrationId)) return null;

  const token = buildEventTicketToken({
    kind,
    churchId: safeChurchId,
    eventId: safeEventId,
    registrationId: safeRegistrationId,
    memberPk: kind === "MEMBER" ? memberPk : null,
    externalRegistrationId: kind === "EXTERNAL" ? externalRegistrationId || safeRegistrationId : null,
  });
  const webTicketUrl = buildEventTicketWebUrl(token, resolvePublicBaseUrl());
  const qrValue = webTicketUrl;
  const ticketCode = buildEventTicketCode(token);
  const qrImageUrl = buildEventTicketQrImageUrl(qrValue);

  return {
    kind,
    token,
    ticketCode,
    qrValue,
    qrImageUrl,
    webTicketUrl,
    registrationId: safeRegistrationId,
    status: String(status || "REGISTERED").trim().toUpperCase(),
    checkedInAt: checkedInAt || null,
    holderName: normalize(holderName) || "Ticket holder",
    holderEmail: normalizeEmail(holderEmail || "") || null,
    holderPhone: normalizePhone(holderPhone || "") || null,
    seatSection: normalize(seatSection) || null,
    seatRow: normalize(seatRow) || null,
    seatNumber: seatNumber == null ? null : Number(seatNumber),
    seatLabel: normalize(seatLabel) || null,
    event: eventRow
      ? {
          id: eventRow?.id || safeEventId,
          churchId: eventRow?.churchId || safeChurchId,
          title: eventRow?.title || "Church event",
          startsAt: eventRow?.startsAt || null,
          endsAt: eventRow?.endsAt || null,
          venue: eventRow?.venue || null,
          seatingMode: normalizeChurchEventSeatingMode(eventRow?.seatingMode),
          seatingSectionName: eventRow?.seatingSectionName || null,
        }
      : null,
  };
}

function buildEventTicketReceiptEmail({ recipientName, eventRow, quantity, unitPrice, totalCharged, reference, ticket }) {
  const safeName = normalize(recipientName) || "there";
  const eventTitle = normalize(eventRow?.title) || "Church event";
  const venue = normalize(eventRow?.venue);
  const startsAt = eventRow?.startsAt ? new Date(eventRow.startsAt) : null;
  const whenLabel = startsAt && !Number.isNaN(startsAt.getTime()) ? startsAt.toLocaleString() : "TBA";
  const qty = Number.isFinite(Number(quantity)) && Number(quantity) > 0 ? Math.max(1, Math.trunc(Number(quantity))) : 1;
  const unit = Number.isFinite(Number(unitPrice)) ? toCurrencyNumber(unitPrice) : null;
  const total = Number.isFinite(Number(totalCharged)) ? toCurrencyNumber(totalCharged) : null;
  const seatLabel = normalize(ticket?.seatLabel);

  const lines = [
    `Hi ${safeName},`,
    "",
    `Your ticket purchase is confirmed for ${eventTitle}.`,
    `When: ${whenLabel}`,
    venue ? `Venue: ${venue}` : null,
    `Quantity: ${qty}`,
    unit != null ? `Unit price: R ${unit.toFixed(2)}` : null,
    total != null ? `Total paid: R ${total.toFixed(2)}` : null,
    seatLabel ? `Seat: ${seatLabel}` : null,
    reference ? `Reference: ${reference}` : null,
    ticket?.ticketCode ? `Ticket code: ${ticket.ticketCode}` : null,
    ticket?.webTicketUrl ? `Ticket link: ${ticket.webTicketUrl}` : null,
    "",
    "Please keep this email as your proof of purchase and check-in.",
    "",
    "Thanks,",
    "ChurPay",
  ].filter(Boolean);

  const ticketHtml = ticket
    ? [
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:16px 0 0;border:2px dashed #0CA896;border-radius:16px;background:#F6F7F5;">',
        '<tr><td align="center" style="padding:18px 16px;">',
        '<p style="margin:0 0 8px;font-size:12px;color:#6B7580;letter-spacing:1px;text-transform:uppercase;font-weight:800;">Ticket code</p>',
        `<p style="margin:0 0 14px;font-size:26px;line-height:1.2;font-weight:800;letter-spacing:1px;color:#111111;">${escapeHtml(
          ticket.ticketCode || "N/A"
        )}</p>`,
        ticket.qrImageUrl
          ? `<img src="${escapeHtml(
              ticket.qrImageUrl
            )}" alt="Event ticket QR code" width="220" height="220" style="display:block;margin:0 auto 12px;border:1px solid #E7ECEA;border-radius:16px;background:#fff;" />`
          : "",
        '<p style="margin:0;font-size:13px;color:#6B7580;">Present this QR code at check-in.</p>',
        ticket.webTicketUrl
          ? `<p style="margin:12px 0 0;"><a href="${escapeHtml(
              ticket.webTicketUrl
            )}" style="display:inline-block;padding:10px 16px;border-radius:999px;background:#1B2430;color:#ffffff;text-decoration:none;font-size:13px;font-weight:800;">Open web ticket</a></p>`
          : "",
        "</td></tr></table>",
      ]
        .filter(Boolean)
        .join("")
    : "";

  const mail = buildBrandedInfoEmail({
    subject: `Ticket receipt: ${eventTitle}`,
    recipientName: safeName,
    headline: "Ticket Purchase Confirmed",
    intro: `Your ticket purchase is confirmed for ${eventTitle}.`,
    statusPill: "EVENT TICKET",
    details: [
      ["When", whenLabel],
      venue ? ["Venue", venue] : null,
      seatLabel ? ["Seat", seatLabel] : null,
      ["Tickets", String(qty)],
      unit != null ? ["Ticket price", `R ${unit.toFixed(2)}`] : null,
      total != null ? ["Amount", `R ${total.toFixed(2)}`] : null,
      reference ? ["Reference", reference] : null,
    ].filter(Boolean),
    notes: ["Keep this email as proof of purchase and check-in."],
    extraHtml: ticketHtml,
    actionLabel: ticket?.webTicketUrl ? "Open web ticket" : "",
    actionUrl: ticket?.webTicketUrl || "",
    webBaseUrl: process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL || "https://churpay.com",
  });

  return {
    subject: mail.subject,
    text: lines.join("\n"),
    html: mail.html,
  };
}

async function upsertEventTicketShortLinkTx(t, { churchId, eventId, registrationKind, registrationId, ticketProof }) {
  const safeChurchId = normalize(churchId);
  const safeEventId = normalize(eventId);
  const kind = normalize(registrationKind).toUpperCase();
  const safeRegistrationId = normalize(registrationId);
  const ticketCode = normalize(ticketProof?.ticketCode).toUpperCase();
  const ticketToken = normalize(ticketProof?.token);
  if (!UUID_REGEX.test(safeChurchId) || !UUID_REGEX.test(safeEventId) || !UUID_REGEX.test(safeRegistrationId)) return null;
  if (kind !== "MEMBER" && kind !== "EXTERNAL") return null;
  if (!ticketCode || !ticketToken) return null;

  return t.oneOrNone(
    `
    insert into church_event_ticket_links (
      church_id,
      event_id,
      registration_kind,
      member_registration_id,
      external_registration_id,
      ticket_code,
      ticket_token,
      updated_at
    )
    values ($1,$2,$3,$4,$5,$6,$7,now())
    on conflict (${kind === "MEMBER" ? "member_registration_id" : "external_registration_id"})
    where ${kind === "MEMBER" ? "member_registration_id" : "external_registration_id"} is not null
    do update set
      ticket_code = excluded.ticket_code,
      ticket_token = excluded.ticket_token,
      updated_at = now()
    returning ticket_code as "ticketCode"
    `,
    [
      safeChurchId,
      safeEventId,
      kind,
      kind === "MEMBER" ? safeRegistrationId : null,
      kind === "EXTERNAL" ? safeRegistrationId : null,
      ticketCode,
      ticketToken,
    ]
  );
}

async function findMemberByContactTx(t, churchId, { email, phone }) {
  const normalizedEmail = normalizeEmail(email);
  const normalizedPhone = normalizePhone(phone);
  if (!normalizedEmail && !normalizedPhone) return null;
  return t.oneOrNone(
    `
    select
      id,
      member_id as "memberId",
      full_name as "fullName",
      email,
      phone
    from members
    where church_id = $1
      and (
        ($2 <> '' and lower(coalesce(email, '')) = $2)
        or ($3 <> '' and regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g') = $3)
      )
    order by
      case when $2 <> '' and lower(coalesce(email, '')) = $2 then 0 else 1 end,
      case when $3 <> '' and regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g') = $3 then 0 else 1 end,
      created_at asc
    limit 1
    `,
    [churchId, normalizedEmail, normalizedPhone]
  );
}

async function upsertMemberEventRegistrationTx(t, { churchId, eventId, member }) {
  const existing = await t.oneOrNone(
    `
    select id, status
    from church_event_registrations
    where church_id=$1 and event_id=$2 and member_pk=$3
    limit 1
    for update
    `,
    [churchId, eventId, member.id]
  );
  const existingStatus = normalize(existing?.status).toUpperCase();
  const alreadyRegistered = CHURCH_EVENT_REGISTRATION_ACTIVE_STATUSES.has(existingStatus);
  const registration = await t.one(
    `
    insert into church_event_registrations (
      church_id, event_id, member_pk, member_id, status, checked_in_at, canceled_at, created_by, updated_by
    )
    values ($1,$2,$3,$4,'REGISTERED',null,null,null,null)
    on conflict (event_id, member_pk)
    do update set
      member_id = excluded.member_id,
      status = 'REGISTERED',
      canceled_at = null,
      updated_at = now()
    returning
      id,
      status,
      seat_section as "seatSection",
      seat_row as "seatRow",
      seat_number as "seatNumber",
      seat_label as "seatLabel",
      created_at as "createdAt",
      updated_at as "updatedAt"
    `,
    [churchId, eventId, member.id, member.memberId || null]
  );
  return { registration, alreadyRegistered };
}

async function upsertExternalEventRegistrationTx(
  t,
  { churchId, eventId, externalRegistrationId, fullName, email, phone, ticketPaymentIntentId }
) {
  const safeEmail = normalizeEmail(email);
  const safePhone = normalizePhone(phone);
  const safeName = normalize(fullName).slice(0, 160) || "Guest";
  const intentId = UUID_REGEX.test(normalize(ticketPaymentIntentId)) ? normalize(ticketPaymentIntentId) : null;

  if (UUID_REGEX.test(normalize(externalRegistrationId))) {
    const current = await t.oneOrNone(
      `
      select
        id,
        status,
        full_name as "fullName",
        email,
        phone,
        seat_section as "seatSection",
        seat_row as "seatRow",
        seat_number as "seatNumber",
        seat_label as "seatLabel"
      from church_event_external_registrations
      where id=$1 and church_id=$2 and event_id=$3
      limit 1
      for update
      `,
      [externalRegistrationId, churchId, eventId]
    );
    if (current?.id) {
      const existingStatus = normalize(current.status).toUpperCase();
      const alreadyRegistered = CHURCH_EVENT_EXTERNAL_ACTIVE_STATUSES.has(existingStatus);
      const updated = await t.one(
        `
        update church_event_external_registrations
        set
          full_name = coalesce(nullif($4,''), full_name),
          email = case when $5 <> '' then $5 else email end,
          phone = case when $6 <> '' then $6 else phone end,
          status = 'REGISTERED',
          ticket_payment_intent_id = coalesce(ticket_payment_intent_id, $7::uuid),
          metadata = coalesce(metadata, '{}'::jsonb) || $8::jsonb,
          updated_at = now()
        where id=$1 and church_id=$2 and event_id=$3
        returning
          id,
          full_name as "fullName",
          email,
          phone,
          status,
          seat_section as "seatSection",
          seat_row as "seatRow",
          seat_number as "seatNumber",
          seat_label as "seatLabel",
          checked_in_at as "checkedInAt"
        `,
        [
          externalRegistrationId,
          churchId,
          eventId,
          safeName,
          safeEmail,
          safePhone,
          intentId,
          JSON.stringify({ source: CHURCH_EVENT_TICKET_SOURCE, stage: "paid_webhook" }),
        ]
      );
      return { registration: updated, alreadyRegistered };
    }
  }

  if (!safeEmail && !safePhone) return null;
  const existing = await t.oneOrNone(
    `
    select id, status
    from church_event_external_registrations
    where church_id = $1
      and event_id = $2
      and (
        ($3 <> '' and lower(coalesce(email, '')) = $3)
        or ($4 <> '' and coalesce(phone, '') = $4)
      )
    order by created_at asc
    limit 1
    for update
    `,
    [churchId, eventId, safeEmail, safePhone]
  );
  const existingStatus = normalize(existing?.status).toUpperCase();
  const alreadyRegistered = CHURCH_EVENT_EXTERNAL_ACTIVE_STATUSES.has(existingStatus);

  const registration = await t.one(
    `
    insert into church_event_external_registrations (
      church_id,
      event_id,
      full_name,
      email,
      phone,
      status,
      source,
      ticket_payment_intent_id,
      metadata,
      created_by,
      updated_by
    )
    values ($1,$2,$3,nullif($4,''),nullif($5,''),'REGISTERED','PUBLIC_LINK',$6,$7::jsonb,null,null)
    on conflict (church_id, event_id, lower(coalesce(email, '')), coalesce(phone, ''))
      -- the unique index is partial; naming its condition lets Postgres use it
      where lower(coalesce(email, '')) <> '' or coalesce(phone, '') <> ''
    do update set
      full_name = excluded.full_name,
      status = 'REGISTERED',
      ticket_payment_intent_id = coalesce(church_event_external_registrations.ticket_payment_intent_id, excluded.ticket_payment_intent_id),
      metadata = coalesce(church_event_external_registrations.metadata, '{}'::jsonb) || excluded.metadata,
      updated_at = now()
    returning
     id,
     full_name as "fullName",
     email,
     phone,
     status,
      seat_section as "seatSection",
      seat_row as "seatRow",
      seat_number as "seatNumber",
      seat_label as "seatLabel",
      checked_in_at as "checkedInAt"
    `,
    [
      churchId,
      eventId,
      safeName,
      safeEmail,
      safePhone,
      intentId,
      JSON.stringify({ source: CHURCH_EVENT_TICKET_SOURCE, stage: "paid_webhook" }),
    ]
  );

  return { registration, alreadyRegistered };
}

async function finalizeEventTicketFromPaidIntentTx(t, intent, payloadParams, providerRef) {
  const note = parseEventTicketNote(intent?.notes);
  const metadata = parseJsonObject(intent?.metadata);
  const source = normalize(intent?.source || metadata?.source || note?.source).toUpperCase();
  if (source !== CHURCH_EVENT_TICKET_SOURCE) return null;

  const eventId = UUID_REGEX.test(note.eventId)
    ? note.eventId
    : UUID_REGEX.test(normalize(metadata?.eventId))
    ? normalize(metadata.eventId)
    : UUID_REGEX.test(normalize(payloadParams?.custom_str2))
    ? normalize(payloadParams.custom_str2)
    : "";
  if (!eventId) return null;

  const churchId = normalize(intent?.church_id);
  if (!UUID_REGEX.test(churchId)) return null;

  const eventRow = await t.oneOrNone(
    `
    select
      e.id,
      e.church_id as "churchId",
      c.name as "churchName",
      e.title,
      e.starts_at as "startsAt",
      e.ends_at as "endsAt",
      e.venue,
      e.is_ticketed as "isTicketed",
      e.price,
      e.seating_mode as "seatingMode",
      e.seating_section_name as "seatingSectionName",
      e.seating_rows as "seatingRows",
      e.seating_seats_per_row as "seatingSeatsPerRow",
      e.seating_auto_assign as "seatingAutoAssign"
    from church_events e
    join churches c on c.id = e.church_id
    where e.id=$1 and e.church_id=$2
    limit 1
    `,
    [eventId, churchId]
  );
  if (!eventRow?.id) return null;

  let registrationKind = "";
  let registrationId = null;
  let alreadyRegistered = false;
  let registrationStatus = "REGISTERED";
  let checkedInAt = null;
  let member = null;
  let memberRegistration = null;
  let external = null;

  const memberPk = UUID_REGEX.test(note.memberPk) ? note.memberPk : UUID_REGEX.test(normalize(metadata?.memberPk)) ? normalize(metadata.memberPk) : "";
  if (memberPk) {
    member = await t.oneOrNone(
      `
      select id, member_id as "memberId", full_name as "fullName", email, phone
      from members
      where id=$1 and church_id=$2
      limit 1
      `,
      [memberPk, churchId]
    );
  }
  if (!member) {
    member = await findMemberByContactTx(t, churchId, {
      email: note.payerEmail || metadata?.payerEmail || intent?.payer_email || payloadParams?.email_address,
      phone: note.payerPhone || metadata?.payerPhone || intent?.payer_phone || payloadParams?.cell_number,
    });
  }

  if (member?.id) {
    const upserted = await upsertMemberEventRegistrationTx(t, { churchId, eventId, member });
    if (upserted?.registration?.id) {
      try {
        const seat = await assignChurchEventSeatTx(t, {
          churchId,
          eventRow,
          registrationKind: "MEMBER",
          registrationId: upserted.registration.id,
        });
        if (seat?.seatLabel) Object.assign(upserted.registration, seat);
      } catch (seatErr) {
        console.warn("[apply-payment-event] event ticket seat assignment skipped", seatErr?.message || seatErr);
      }
    }
    registrationKind = "MEMBER";
    memberRegistration = upserted?.registration || null;
    registrationId = upserted?.registration?.id || null;
    alreadyRegistered = upserted?.alreadyRegistered === true;
    registrationStatus = normalize(upserted?.registration?.status || "REGISTERED").toUpperCase();
    checkedInAt = upserted?.registration?.checkedInAt || null;
  } else {
    const externalUpsert = await upsertExternalEventRegistrationTx(t, {
      churchId,
      eventId,
      externalRegistrationId:
        note.externalRegistrationId || (UUID_REGEX.test(normalize(metadata?.externalRegistrationId)) ? normalize(metadata.externalRegistrationId) : ""),
      fullName: note.payerName || metadata?.payerName || intent?.payer_name || intent?.member_name || "Guest",
      email: note.payerEmail || metadata?.payerEmail || intent?.payer_email || payloadParams?.email_address,
      phone: note.payerPhone || metadata?.payerPhone || intent?.payer_phone || payloadParams?.cell_number,
      ticketPaymentIntentId: intent?.id || null,
    });
    if (externalUpsert?.registration?.id) {
      external = externalUpsert.registration;
      try {
        const seat = await assignChurchEventSeatTx(t, {
          churchId,
          eventRow,
          registrationKind: "EXTERNAL",
          registrationId: external.id,
        });
        if (seat?.seatLabel) Object.assign(external, seat);
      } catch (seatErr) {
        console.warn("[apply-payment-event] external event ticket seat assignment skipped", seatErr?.message || seatErr);
      }
      registrationKind = "EXTERNAL";
      registrationId = external.id;
      alreadyRegistered = externalUpsert?.alreadyRegistered === true;
      registrationStatus = normalize(external?.status || "REGISTERED").toUpperCase();
      checkedInAt = external?.checkedInAt || null;
    }
  }

  if (!registrationKind) return null;

  const quantityRaw = Number(note.quantity || metadata?.quantity || 1);
  const quantity = Number.isFinite(quantityRaw) && quantityRaw > 0 ? Math.max(1, Math.trunc(quantityRaw)) : 1;
  const unitPriceRaw = Number(note.unitPrice ?? metadata?.unitPrice ?? eventRow?.price);
  const unitPrice = Number.isFinite(unitPriceRaw) ? toCurrencyNumber(unitPriceRaw) : null;
  const totalChargedRaw = Number(intent?.amount_gross ?? intent?.amount ?? 0);
  const totalCharged = Number.isFinite(totalChargedRaw) ? toCurrencyNumber(totalChargedRaw) : null;
  const reference = normalize(intent?.m_payment_id || providerRef || intent?.id);
  const recipientName = normalize(
    member?.fullName ||
      external?.fullName ||
      note?.payerName ||
      metadata?.payerName ||
      intent?.payer_name ||
      [payloadParams?.name_first, payloadParams?.name_last].filter(Boolean).join(" ") ||
      "there"
  );
  const recipientEmail = normalizeEmail(
    member?.email || external?.email || note?.payerEmail || metadata?.payerEmail || intent?.payer_email || payloadParams?.email_address
  );
  const ticketProof = buildEventTicketProof({
    registrationKind,
    churchId,
    eventId,
    registrationId,
    memberPk: member?.id || null,
    externalRegistrationId: external?.id || null,
    status: registrationStatus || "REGISTERED",
    checkedInAt,
    holderName: recipientName,
    holderEmail: recipientEmail,
    holderPhone: member?.phone || external?.phone || note?.payerPhone || metadata?.payerPhone || intent?.payer_phone || payloadParams?.cell_number || null,
    seatSection: memberRegistration?.seatSection || external?.seatSection || null,
    seatRow: memberRegistration?.seatRow || external?.seatRow || null,
    seatNumber: memberRegistration?.seatNumber ?? external?.seatNumber ?? null,
    seatLabel: memberRegistration?.seatLabel || external?.seatLabel || null,
    eventRow,
  });

  if (ticketProof?.ticketCode && ticketProof?.token) {
    try {
      const shortLink = await upsertEventTicketShortLinkTx(t, {
        churchId,
        eventId,
        registrationKind,
        registrationId,
        ticketProof,
      });
      const shortCode = normalize(shortLink?.ticketCode || ticketProof.ticketCode).toUpperCase();
      ticketProof.shortTicketUrl = buildEventTicketShortUrl(shortCode);
    } catch (linkErr) {
      console.warn("[apply-payment-event] event ticket short link skipped", linkErr?.message || linkErr);
      ticketProof.shortTicketUrl = "";
    }
  }

  const emailPayload = recipientEmail
    ? (() => {
        const receipt = buildEventTicketReceiptEmail({
          recipientName,
          eventRow,
          quantity,
          unitPrice,
          totalCharged,
          reference,
          ticket: ticketProof,
        });
        return {
          to: recipientEmail,
          subject: receipt.subject,
          text: receipt.text,
          html: receipt.html,
        };
      })()
    : null;

  const buyerNotification =
    registrationKind === "MEMBER" && member?.id
      ? {
          memberId: member.id,
          type: "CHURCH_EVENT_TICKET_PAID",
          title: "Event ticket confirmed",
          body: `${normalize(eventRow?.title) || "Your event"} ticket payment was confirmed.`,
          data: {
            churchId,
            eventId,
            paymentIntentId: intent.id,
            reference: reference || null,
            quantity,
            totalCharged,
            registrationKind,
            registrationId,
            alreadyRegistered,
            ticketCode: ticketProof?.ticketCode || null,
            ticketUrl: ticketProof?.webTicketUrl || null,
            ticketShortUrl: ticketProof?.shortTicketUrl || null,
          },
          sendPush: true,
        }
      : null;
  const holderPhone = normalizePhone(
    member?.phone || external?.phone || note?.payerPhone || metadata?.payerPhone || intent?.payer_phone || payloadParams?.cell_number || ""
  );
  const ticketMessage =
    ticketProof?.ticketCode && (member?.id || holderPhone)
      ? {
          churchId,
          memberPk: member?.id || null,
          toPhone: member?.id ? null : holderPhone,
          templateKey: "event_ticket",
          preferredChannels: ["WHATSAPP", "SMS"],
          title: "Event ticket confirmed",
          body: `${normalize(eventRow?.title) || "Your event"} ticket is ready. Code ${ticketProof.ticketCode}.`,
          vars: {
            firstName: normalize(recipientName).split(/\s+/)[0] || "Friend",
            churchName: normalize(eventRow?.churchName) || "your church",
            eventName: normalize(eventRow?.title) || "your event",
            eventDate: eventRow?.startsAt ? new Date(eventRow.startsAt).toLocaleString() : "TBA",
            ticketCode: ticketProof.ticketCode,
            ticketUrl: ticketProof.webTicketUrl || "",
            ticketShortUrl: ticketProof.shortTicketUrl || ticketProof.webTicketUrl || "",
          },
        }
      : null;

  return {
    registrationKind,
    registrationId,
    alreadyRegistered,
    email: emailPayload,
    buyerNotification,
    ticketMessage,
    ticket: ticketProof,
  };
}

async function listChurchStaffMembers(churchId) {
  const id = normalize(churchId);
  if (!id) return [];
  return db.manyOrNone(
    `
    select id, full_name as "fullName", role
    from members
    where church_id=$1 and lower(role) in ('admin','accountant','finance','pastor','volunteer','usher')
    order by created_at asc
    `,
    [id]
  );
}

async function buildGrowthSubscriptionConfirmationPayloadTx(
  t,
  { intent = null, subscription = null, planCode = null, providerReference = null } = {}
) {
  const churchId = normalize(intent?.church_id);
  if (!churchId) return null;

  let recipientEmail = normalizeEmail(intent?.payer_email);
  let recipientName = normalize(intent?.payer_name || intent?.member_name);
  if (!recipientEmail) {
    const admin = await t.oneOrNone(
      `
      select
        email,
        full_name as "fullName"
      from members
      where church_id = $1
        and lower(role) = 'admin'
        and coalesce(email, '') <> ''
      order by created_at asc
      limit 1
      `,
      [churchId]
    );
    recipientEmail = normalizeEmail(admin?.email);
    if (!recipientName) recipientName = normalize(admin?.fullName);
  }
  if (!recipientEmail) return null;

  const church = await t.oneOrNone("select name from churches where id=$1 limit 1", [churchId]);
  const plan = churchSubscriptionPlanConfig(planCode || subscription?.planCode || null);
  const amountCents = Math.round(toCurrencyNumber(Number(intent?.amount || 0)) * 100);
  const message = buildGrowthSubscriptionConfirmationEmail({
    recipientName,
    churchName: church?.name || "",
    planCode: plan.code,
    amountCents: amountCents > 0 ? amountCents : plan.priceCents,
    currency: String(intent?.currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR",
    periodEnd: subscription?.currentPeriodEnd || null,
    paymentReference: providerReference || intent?.m_payment_id || intent?.id || "",
    webBaseUrl: resolvePublicBaseUrl(),
  });

  return {
    to: recipientEmail,
    subject: message.subject,
    text: message.text,
    html: message.html,
  };
}

async function resolveTransactionFundIdTx(t, churchId, preferredFundId = null) {
  const normalizedChurchId = normalize(churchId);
  if (!normalizedChurchId) return null;

  const preferred = normalize(preferredFundId);
  if (preferred) {
    const preferredRow = await t.oneOrNone("select id from funds where id=$1 and church_id=$2 limit 1", [
      preferred,
      normalizedChurchId,
    ]);
    if (preferredRow?.id) return preferredRow.id;
  }

  const requiredFunds = [
    { code: "general", name: "General Offering" },
    { code: "tithe", name: "Tithe" },
  ];

  for (const fund of requiredFunds) {
    await t.none(
      `insert into funds (church_id, code, name, active)
       values ($1, $2, $3, true)
       on conflict (church_id, code)
       do update set
         active=true,
         name=case
           when nullif(trim(coalesce(funds.name, '')), '') is null
             or lower(trim(coalesce(funds.name, ''))) in ('general giving', 'general')
           then excluded.name
           else funds.name
         end`,
      [normalizedChurchId, fund.code, fund.name]
    );
  }

  const general = await t.oneOrNone(
    "select id from funds where church_id=$1 and lower(code)='general' and coalesce(active, true)=true limit 1",
    [normalizedChurchId]
  );
  if (general?.id) return general.id;

  const anyActive = await t.oneOrNone(
    "select id from funds where church_id=$1 and coalesce(active, true)=true order by created_at asc limit 1",
    [normalizedChurchId]
  );
  if (anyActive?.id) return anyActive.id;

  const createdGeneral = await t.oneOrNone(
    "select id from funds where church_id=$1 and lower(code)='general' limit 1",
    [normalizedChurchId]
  );
  if (createdGeneral?.id) return createdGeneral.id;

  const anyFund = await t.oneOrNone("select id from funds where church_id=$1 order by created_at asc limit 1", [
    normalizedChurchId,
  ]);
  return anyFund?.id || null;
}

function makeEventType(event, status) {
  if (normalize(event?.type)) return normalize(event.type).toUpperCase();
  if (status === "PAID") return "PAYMENT_COMPLETED";
  if (status === "FAILED") return "PAYMENT_FAILED";
  if (status === "CANCELLED") return "PAYMENT_CANCELLED";
  if (status === "REFUNDED") return "PAYMENT_REFUNDED";
  return "PAYMENT_UPDATED";
}

async function recordPaymentEventTx(t, event, intent, status, occurredAt, params) {
  const provider = normalize(event?.provider).toLowerCase() || "paystack";
  const providerEventId = normalize(event?.providerEventId || event?.providerRef || "");
  const eventType = makeEventType(event, status);
  const bodyPayload = params && typeof params === "object" ? params : {};
  const metadata = event?.metadata && typeof event.metadata === "object" ? event.metadata : {};
  const hash = payloadHash(bodyPayload);
  const amount = Number.isFinite(Number(event?.amount)) ? toCurrencyNumber(event.amount) : null;
  const currency = normalize(event?.currency).toUpperCase() || "ZAR";
  const churchId = normalize(event?.churchId || intent?.church_id) || null;
  const source = normalize(event?.source || intent?.source).toUpperCase() || null;

  const inserted = await t.oneOrNone(
    `
    insert into payment_events (
      intent_id,
      provider,
      provider_event_id,
      type,
      status,
      amount,
      currency,
      church_id,
      source,
      payload,
      metadata,
      payload_hash,
      occurred_at
    )
    values (
      $1,$2,nullif($3,''),$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13
    )
    on conflict do nothing
    returning id
    `,
    [
      intent?.id || null,
      provider,
      providerEventId || null,
      eventType,
      status,
      amount,
      currency,
      churchId,
      source,
      JSON.stringify(bodyPayload),
      JSON.stringify(metadata),
      hash,
      occurredAt,
    ]
  );

  return {
    inserted: Boolean(inserted?.id),
    idempotent: !inserted?.id,
    paymentEventId: inserted?.id || null,
  };
}

function makeApplyError(message, statusCode = 400) {
  const err = new Error(message);
  err.statusCode = statusCode;
  err.publicMessage = message;
  return err;
}

async function sendPostCommitNotifications(result) {
  const requesterNotification = result?.requesterNotification || null;
  if (requesterNotification?.memberId) {
    try {
      await createNotification(requesterNotification);
    } catch (err) {
      console.error("[payment-events] notify requester failed", err?.message || err);
    }
  }

  const staffNotifications = Array.isArray(result?.staffNotifications) ? result.staffNotifications : [];
  for (const payload of staffNotifications) {
    if (!payload?.memberId) continue;
    try {
      await createNotification(payload);
    } catch (err) {
      console.error("[payment-events] notify staff failed", err?.message || err);
    }
  }

  const extraNotifications = Array.isArray(result?.extraNotifications) ? result.extraNotifications : [];
  for (const payload of extraNotifications) {
    if (!payload?.memberId) continue;
    try {
      await createNotification(payload);
    } catch (err) {
      console.error("[payment-events] notify extra failed", err?.message || err);
    }
  }

  const emailQueue = Array.isArray(result?.emails) ? result.emails : [];
  for (const emailPayload of emailQueue) {
    if (!emailPayload?.to) continue;
    try {
      await sendEmail({
        to: emailPayload.to,
        subject: emailPayload.subject || "ChurPay confirmation",
        html: emailPayload.html || "",
        text: emailPayload.text || "",
      });
    } catch (err) {
      console.error("[payment-events] email proof failed", err?.message || err);
    }
  }

  const messageQueue = Array.isArray(result?.messages) ? result.messages : [];
  for (const messagePayload of messageQueue) {
    try {
      if (messagePayload?.memberPk) {
        await dispatchMessage({
          churchId: messagePayload.churchId,
          memberPk: messagePayload.memberPk,
          templateKey: messagePayload.templateKey,
          vars: messagePayload.vars || {},
          preferredChannels: messagePayload.preferredChannels || ["WHATSAPP", "SMS"],
          title: messagePayload.title || null,
          body: messagePayload.body || null,
        });
      } else if (messagePayload?.toPhone) {
        await dispatchContactMessage({
          churchId: messagePayload.churchId,
          toPhone: messagePayload.toPhone,
          templateKey: messagePayload.templateKey,
          vars: messagePayload.vars || {},
          preferredChannels: messagePayload.preferredChannels || ["WHATSAPP", "SMS"],
        });
      }
    } catch (err) {
      console.error("[payment-events] message delivery failed", err?.message || err);
    }
  }
}

export async function applyPaymentEvent(event) {
  if (!event || typeof event !== "object") {
    throw makeApplyError("payment event is required", 400);
  }
  const provider = normalize(event.provider).toLowerCase() || "paystack";
  // wappoint = card-machine gifts, only after WAPPoint's signed notice (routes.card-machine.js)
  if (!["payfast", "paystack", "wappoint"].includes(provider)) {
    throw makeApplyError("unsupported payment provider", 400);
  }
  const providerDisplayName = provider === "paystack" ? "Paystack" : provider === "wappoint" ? "Card machine" : "Legacy provider";

  const payloadParams =
    (event.payload && typeof event.payload === "object" ? event.payload : null) ||
    (event.metadata?.rawParams && typeof event.metadata.rawParams === "object" ? event.metadata.rawParams : {});
  const normalizedStatus = toIntentStatus(event.status);
  const occurredAt = normalizeOccurredAt(event.occurredAt);
  const providerRef = normalize(event.providerRef || payloadParams?.pf_payment_id || payloadParams?.id || payloadParams?.reference) || null;
  const payfastToken = provider === "payfast" ? extractPayfastToken(payloadParams) : "";
  const paystackAuthorization = provider === "paystack" ? extractPaystackAuthorization(payloadParams) : null;
  const paystackSubscriptionCode = provider === "paystack" ? extractPaystackSubscriptionCode(payloadParams) : "";
  const planCode = normalizeChurchSubscriptionPlanCode(
    payloadParams?.custom_str2 ||
      event?.metadata?.paystackMetadata?.planCode ||
      event?.metadata?.paystackMetadata?.plan_code ||
      event?.metadata?.planCode ||
      event?.metadata?.plan_code ||
      null
  );

  const txResult = await db.tx(async (t) => {
    let intent = null;
    if (normalize(event.intentId) && UUID_REGEX.test(normalize(event.intentId))) {
      intent = await t.oneOrNone("select * from payment_intents where id=$1 limit 1", [normalize(event.intentId)]);
    }
    if (!intent && normalize(event.providerIntentRef)) {
      intent = await t.oneOrNone("select * from payment_intents where m_payment_id=$1 limit 1", [
        normalize(event.providerIntentRef),
      ]);
    }

    let recurring =
      event?.metadata?.recurringSnapshot && typeof event.metadata.recurringSnapshot === "object"
        ? event.metadata.recurringSnapshot
        : null;

    if (!recurring) {
      const recurringIdFromCustom = normalize(payloadParams?.custom_str3);
      if (UUID_REGEX.test(recurringIdFromCustom)) {
        recurring = await t.oneOrNone("select * from recurring_givings where id=$1 limit 1", [recurringIdFromCustom]);
      } else if (payfastToken) {
        recurring = await t.oneOrNone("select * from recurring_givings where payfast_token=$1 limit 1", [payfastToken]);
      }
    }

    const mPaymentId = normalize(event.providerIntentRef || payloadParams?.m_payment_id || "") || makeRecurringMpaymentId();
    const growthMarker = normalize(payloadParams?.custom_str4).toUpperCase();
    const isGrowthSubscription =
      growthMarker === CHURPAY_GROWTH_SUBSCRIPTION_SOURCE || isGrowthSubscriptionSource(intent?.source || event?.source);

    if (!intent && recurring && normalizedStatus === "PAID") {
      if (providerRef) {
        const alreadyTx = await t.oneOrNone(
          "select id from transactions where provider=$1 and provider_payment_id=$2 limit 1",
          [provider, providerRef]
        );
        if (alreadyTx) {
          const evt = await recordPaymentEventTx(t, event, null, normalizedStatus, occurredAt, payloadParams);
          return {
            ok: true,
            idempotent: true,
            skipped: true,
            reason: "provider_payment_already_processed",
            paymentEventId: evt.paymentEventId,
          };
        }
      }

      const nextCycle = Math.max(1, Number(recurring.cycles_completed || 0) + 1);
      const recurringAmount = toCurrencyNumber(recurring.donation_amount || 0);
      const recurringFee = toCurrencyNumber(recurring.platform_fee_amount || 0);
      const recurringGross = toCurrencyNumber(recurring.gross_amount || recurringAmount + recurringFee);
      const feeCfg = readFeeConfig();

      intent = await t.one(
        `
        insert into payment_intents (
          church_id, fund_id, amount, currency, status,
          member_name, member_phone, payer_name, payer_phone, payer_email, payer_type,
          channel, provider, provider_payment_id, m_payment_id, item_name,
          platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
          source, recurring_giving_id, recurring_cycle_no,
          service_date, notes, provider_intent_ref, metadata,
          created_at, updated_at
        ) values (
          $1,$2,$3,'ZAR','PENDING',
          null,null,$4,$5,$6,'member',
          'app','payfast',null,$7,$8,
          $9,$10,$11,$12,$13,$14,
          'RECURRING',$15,$16,
          now()::date,null,$7,$17::jsonb,
          now(),now()
        )
        returning *
        `,
        [
          recurring.church_id,
          recurring.fund_id,
          recurringAmount,
          normalize([payloadParams?.name_first, payloadParams?.name_last].filter(Boolean).join(" ")) || "Recurring donor",
          normalize(payloadParams?.cell_number || payloadParams?.payer_phone) || null,
          normalize(payloadParams?.email_address) || null,
          mPaymentId,
          normalize(payloadParams?.item_name || `Recurring giving #${nextCycle}`).slice(0, 100),
          recurringFee,
          feeCfg.pct,
          feeCfg.fixed,
          recurringGross,
          toCurrencyNumber(recurringFee * feeCfg.superPct),
          feeCfg.superPct,
          recurring.id,
          nextCycle,
          JSON.stringify({
            source: "RECURRING",
            recurringGivingId: recurring.id,
            cycleNo: nextCycle,
            generatedFromWebhook: true,
          }),
        ]
      );
    }

    const eventRow = await recordPaymentEventTx(t, event, intent, normalizedStatus, occurredAt, payloadParams);
    if (eventRow.idempotent) {
      return {
        ok: true,
        idempotent: true,
        intentId: intent?.id || null,
        paymentEventId: eventRow.paymentEventId,
      };
    }

    if (!intent) {
      const fallbackChurchId = normalize(event?.churchId || payloadParams?.custom_str1);
      if (isGrowthSubscription && fallbackChurchId && ["PAID", "FAILED", "CANCELLED"].includes(normalizedStatus)) {
        // the plan's price, or the church's agreed price, plus any extra branches (R149 each): anything else is refused
        const acceptable = await acceptableSubscriptionAmountsCents(
          fallbackChurchId,
          planCode,
          Number(churchSubscriptionPlanConfig(planCode).priceCents || 0),
          t
        );
        const incomingAmount = toCurrencyNumber(Number(event?.amount || payloadParams?.amount_gross || 0));
        if (!Number.isFinite(incomingAmount) || incomingAmount <= 0 || !acceptable.has(Math.round(incomingAmount * 100))) {
          throw makeApplyError("subscription amount mismatch", 400);
        }

        const subscriptionEventType =
          normalizedStatus === "PAID"
            ? "PAYMENT_OK"
            : normalizedStatus === "FAILED"
            ? "PAYMENT_FAILED"
            : "CANCELED";

        const ledgerIntent =
          normalizedStatus === "PAID"
            ? await upsertGrowthSubscriptionPaymentIntentTx(t, {
                churchId: fallbackChurchId,
                planCode,
                provider,
                providerRef,
                mPaymentId: mPaymentId || event?.providerIntentRef || providerRef || event?.providerEventId || null,
                amount: incomingAmount,
                currency: event?.currency || payloadParams?.currency || "ZAR",
                payloadParams,
                event,
              })
            : null;

        await applySubscriptionPaymentEvent({
          churchId: fallbackChurchId,
          eventType: subscriptionEventType,
          planCode,
          provider,
          providerPaymentId: providerRef || mPaymentId || event?.providerEventId || null,
          providerSubscriptionId: paystackSubscriptionCode || payfastToken || null,
          eventKey: buildSubscriptionEventKey({
            eventType: subscriptionEventType,
            providerPaymentId: providerRef || mPaymentId || event?.providerEventId || null,
            paymentIntentId: null,
            churchId: fallbackChurchId,
          }),
          payload: {
            mPaymentId,
            pfPaymentId: providerRef,
            paystackSubscriptionCode: paystackSubscriptionCode || null,
            customStr2: payloadParams?.custom_str2 || null,
            customStr3: payloadParams?.custom_str3 || null,
            fallbackMode: true,
          },
          // the amount paid: without it no paid invoice is made and Finance misses the payment (2026-10-27)
          amountCents: normalizedStatus === "PAID" ? Math.round(incomingAmount * 100) : null,
          actorType: "SYSTEM",
          actorId: null,
        });

        return {
          ok: true,
          idempotent: false,
          fallbackApplied: true,
          churchId: fallbackChurchId,
          status: normalizedStatus,
          intentId: ledgerIntent?.id || null,
          paymentEventId: eventRow.paymentEventId,
        };
      }

      return {
        ok: true,
        idempotent: false,
        ignored: true,
        reason: "unknown_m_payment_id",
        paymentEventId: eventRow.paymentEventId,
      };
    }

    if (!recurring && intent.recurring_giving_id) {
      recurring = await t.oneOrNone("select * from recurring_givings where id=$1", [intent.recurring_giving_id]);
    }

    const grossRaw = payloadParams?.amount_gross ?? payloadParams?.amount ?? event?.amount ?? "0";
    const gross = Number(grossRaw);
    const amountBase = Number(intent.amount || 0);
    const feeCfg = readFeeConfig();
    const feeFromIntent = Number(intent.platform_fee_amount);
    const computedFee = Number.isFinite(feeFromIntent) ? feeFromIntent : platformFeeFor(amountBase, feeCfg);
    const expectedGross = Number(intent.amount_gross);
    const expected = Number.isFinite(expectedGross) ? expectedGross : toCurrencyNumber(amountBase + computedFee);

    if (!Number.isFinite(gross) || !Number.isFinite(expected)) {
      throw makeApplyError("invalid amount", 400);
    }
    if (Number(gross.toFixed(2)) !== Number(expected.toFixed(2))) {
      throw makeApplyError("amount mismatch", 400);
    }

    const payfastFeeAmount = toCurrencyNumber(Math.abs(Number(payloadParams?.amount_fee || 0)));
    const churchNetAmount = toCurrencyNumber(Math.max(0, Number(intent.amount || 0) - payfastFeeAmount));

    if (normalizedStatus === "PAID") {
      if (isGrowthSubscription) {
        await t.none(
          `
          update payment_intents
          set
            status='PAID',
            provider=$7,
            provider_payment_id=$2,
            payfast_fee_amount=$3,
            church_net_amount=$4,
            provider_intent_ref = coalesce(provider_intent_ref, nullif($5, '')),
            metadata = coalesce(metadata, '{}'::jsonb) || $6::jsonb,
            updated_at=now()
          where id=$1
          `,
          [
            intent.id,
            providerRef,
            payfastFeeAmount,
            churchNetAmount,
            mPaymentId,
            JSON.stringify({ webhookSource: provider, providerEventId: event.providerEventId || null }),
            provider,
          ]
        );

        const subscriptionResult = await applySubscriptionPaymentEvent({
          churchId: intent.church_id,
          eventType: "PAYMENT_OK",
          planCode,
          provider,
          providerPaymentId: providerRef || intent.id,
          providerSubscriptionId: paystackSubscriptionCode || payfastToken || null,
          eventKey: buildSubscriptionEventKey({
            eventType: "PAYMENT_OK",
            providerPaymentId: providerRef,
            paymentIntentId: intent.id,
            churchId: intent.church_id,
          }),
          payload: {
            mPaymentId,
            pfPaymentId: providerRef,
            paystackSubscriptionCode: paystackSubscriptionCode || null,
            customStr2: payloadParams?.custom_str2 || null,
            customStr3: payloadParams?.custom_str3 || null,
            retryCycleAt: intent?.metadata?.retryCycleAt || null,
            providerNextPaymentDate: intent?.metadata?.providerNextPaymentDate || null,
          },
          // the amount paid makes the PAID invoice, which is how Finance counts plan income (founder 2026-10-27: Great
          // Commission's R499 of 21 Oct showed as R0 under Subscriptions)
          amountCents: Math.round(toCurrencyNumber(Number(intent?.amount || 0)) * 100) || null,
          actorType: "SYSTEM",
          actorId: null,
          skipConfirmationEmail: true,
        });

        const confirmationEmail = await buildGrowthSubscriptionConfirmationPayloadTx(t, {
          intent,
          subscription: subscriptionResult?.subscription || null,
          planCode,
          providerReference: providerRef,
        });

        const result = {
          ok: true,
          idempotent: false,
          intentId: intent.id,
          status: "PAID",
          paymentEventId: eventRow.paymentEventId,
        };
        if (confirmationEmail) {
          result.emails = [confirmationEmail];
        }
        return result;
      }

      const transactionFundId = await resolveTransactionFundIdTx(t, intent.church_id, intent.fund_id);
      if (!transactionFundId) {
        throw makeApplyError("No active fund configured for this church.", 409);
      }
      const intentMetadata = parseJsonObject(intent.metadata);
      const rawProjectId = normalize(intent.project_id || intentMetadata.projectId || intentMetadata.project_id);
      let transactionProjectId = null;
      if (UUID_REGEX.test(rawProjectId)) {
        const project = await t.oneOrNone(
          `
          select id
          from church_projects
          where id = $1 and church_id = $2 and fund_id = $3
          limit 1
          `,
          [rawProjectId, intent.church_id, transactionFundId]
        );
        transactionProjectId = project?.id || null;
      }

      const intentPayerType = normalize(intent.payer_type || "member").toLowerCase() || "member";
      const metadataAnonymous = ["1", "true", "yes", "on"].includes(String(intentMetadata?.anonymous || "").trim().toLowerCase());
      const isAnonymousIntent = intentPayerType === "anonymous" || metadataAnonymous;
      const transactionPayerType = isAnonymousIntent ? "anonymous" : intent.payer_type || "member";
      const transactionPayerName = isAnonymousIntent
        ? normalize(intent.payer_name) || "Anonymous donor"
        : intent.payer_name || intent.member_name || null;
      const transactionPayerPhone = isAnonymousIntent ? null : intent.payer_phone || intent.member_phone || null;
      const transactionPayerEmail = isAnonymousIntent ? null : intent.payer_email || null;

      let createdTransactionId = null;
      await t.none(
        `
        update payment_intents
        set
          status='PAID',
          provider=$8,
          provider_payment_id=$2,
          payfast_fee_amount=$3,
          church_net_amount=$4,
          provider_intent_ref = coalesce(provider_intent_ref, nullif($5, '')),
          metadata = coalesce(metadata, '{}'::jsonb) || $6::jsonb,
          fund_id = coalesce(fund_id, $7::uuid),
          updated_at=now()
        where id=$1
        `,
        [
          intent.id,
          providerRef,
          payfastFeeAmount,
          churchNetAmount,
          mPaymentId,
          JSON.stringify({ webhookSource: provider, providerEventId: event.providerEventId || null }),
          transactionFundId,
          provider,
        ]
      );

      const existing = await t.oneOrNone("select id from transactions where payment_intent_id=$1 limit 1", [intent.id]);
      if (!existing) {
        const platformFeeAmount = toCurrencyNumber(
          intent.platform_fee_amount ?? platformFeeFor(intent.amount, feeCfg)
        );
        const amountGross = toCurrencyNumber(intent.amount_gross ?? Number(intent.amount || 0) + platformFeeAmount);
        const superadminCutPct = Number.isFinite(Number(intent.superadmin_cut_pct))
          ? Number(intent.superadmin_cut_pct)
          : feeCfg.superPct;
        const superadminCutAmount = toCurrencyNumber(intent.superadmin_cut_amount ?? platformFeeAmount * superadminCutPct);
        const insertedTx = await t.one(
          `insert into transactions (
             church_id,
             fund_id,
             payment_intent_id,
             giving_link_id,
             on_behalf_of_member_id,
             recurring_giving_id,
             recurring_cycle_no,
             amount,
             platform_fee_amount,
             platform_fee_pct,
             platform_fee_fixed,
             payfast_fee_amount,
             church_net_amount,
             amount_gross,
             superadmin_cut_amount,
             superadmin_cut_pct,
             payer_name,
             payer_phone,
             payer_email,
             payer_type,
             reference,
             channel,
             provider,
             provider_payment_id,
             project_id
           ) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)
           returning id`,
          [
            intent.church_id,
            transactionFundId,
            intent.id,
            intent.giving_link_id || null,
            intent.on_behalf_of_member_id || null,
            intent.recurring_giving_id || null,
            intent.recurring_cycle_no || null,
            intent.amount,
            platformFeeAmount,
            Number(intent.platform_fee_pct ?? feeCfg.pct),
            Number(intent.platform_fee_fixed ?? feeCfg.fixed),
            payfastFeeAmount,
            churchNetAmount,
            amountGross,
            superadminCutAmount,
            superadminCutPct,
            transactionPayerName,
            transactionPayerPhone,
            transactionPayerEmail,
            transactionPayerType,
            intent.m_payment_id,
            intent.channel || "app",
            provider,
            providerRef,
            transactionProjectId,
          ]
        );
        createdTransactionId = insertedTx?.id || null;

        if (shouldTrackExternalDonorIntent(intent)) {
          await upsertChurchDonor(
            {
              churchId: intent.church_id,
              payerName: intent.payer_name || intent.member_name || null,
              payerEmail: intent.payer_email || null,
              payerPhone: intent.payer_phone || intent.member_phone || null,
              amount: intent.amount || null,
              paymentIntentId: intent.id,
              transactionId: insertedTx?.id || null,
              source: intent.source || intent.payer_type || "PAYFAST_ITN",
            },
            t
          );
        }

        if (intent.giving_link_id) {
          await t.none(
            `
            update giving_links
            set
              use_count = least(coalesce(use_count,0) + 1, coalesce(max_uses, 1)),
              status = case
                when least(coalesce(use_count,0) + 1, coalesce(max_uses, 1)) >= coalesce(max_uses, 1) then 'PAID'
                else 'ACTIVE'
              end,
              paid_at = case
                when least(coalesce(use_count,0) + 1, coalesce(max_uses, 1)) >= coalesce(max_uses, 1) then coalesce(paid_at, now())
                else paid_at
              end,
              paid_payment_intent_id = case
                when least(coalesce(use_count,0) + 1, coalesce(max_uses, 1)) >= coalesce(max_uses, 1) then coalesce(paid_payment_intent_id, $2)
                else paid_payment_intent_id
              end
            where id = $1
            `,
            [intent.giving_link_id, intent.id]
          );
        }

      } else {
        await t.none(
          `
          update transactions
          set
            provider_payment_id = coalesce(provider_payment_id, $2),
            payfast_fee_amount = $3,
            church_net_amount = $4
          where payment_intent_id = $1
          `,
          [intent.id, providerRef, payfastFeeAmount, churchNetAmount]
        );
      }

      const paidSource = normalize(intent.source || intentMetadata.source).toUpperCase();
      if (paidSource === FORM_PAYMENT_SOURCE) {
        const formSubmissionId = normalize(intentMetadata.submissionId || intentMetadata.formSubmissionId);
        if (UUID_REGEX.test(formSubmissionId)) {
          await t.none(
            `
            update churpay_form_submissions
            set
              payment_status = 'PAID',
              status = case
                when status in ('REJECTED', 'CANCELLED') then status
                else 'CONFIRMED'
              end,
              payment_method = coalesce(payment_method, 'PAYSTACK'),
              payment_intent_id = coalesce(payment_intent_id, $2::uuid),
              confirmed_at = coalesce(confirmed_at, now()),
              metadata = coalesce(metadata, '{}'::jsonb) || $3::jsonb,
              updated_at = now()
            where id = $1
            `,
            [
              formSubmissionId,
              intent.id,
              JSON.stringify({
                paystack: {
                  paidAt: new Date().toISOString(),
                  paymentIntentId: intent.id,
                  provider,
                  providerPaymentId: providerRef || null,
                  transactionId: createdTransactionId || existing?.id || null,
                },
              }),
            ]
          );
        }
      }

      let privateMemberForIntent = null;
      const privateMemberId = normalize(intentMetadata?.memberId);
      if (UUID_REGEX.test(privateMemberId)) {
        privateMemberForIntent = await t.oneOrNone(
          `
          select id, email, phone, full_name as "fullName"
          from members
          where id=$1
          limit 1
          `,
          [privateMemberId]
        );
      }

      if (intent.recurring_giving_id) {
        const cycleNo = Math.max(1, Number(intent.recurring_cycle_no || 1));
        await t.none(
          `
          update recurring_givings
          set
            payfast_token = coalesce(payfast_token, nullif($2, '')),
            provider = coalesce(provider, $4),
            paystack_authorization_code = coalesce(paystack_authorization_code, nullif($5, '')),
            paystack_authorization_email = coalesce(paystack_authorization_email, nullif($6, '')),
            paystack_authorization_signature = coalesce(paystack_authorization_signature, nullif($7, '')),
            paystack_last_reference = case when $4 = 'paystack' then $8 else paystack_last_reference end,
            cycles_completed = greatest(coalesce(cycles_completed, 0), $3),
            status = case
              when coalesce(status, '') in ('CANCELLED', 'FAILED') then status
              when coalesce(cycles, 0) > 0 and greatest(coalesce(cycles_completed, 0), $3) >= cycles then 'COMPLETED'
              else 'ACTIVE'
            end,
            last_charged_at = now(),
            next_billing_date = case
              when coalesce(cycles, 0) > 0 and greatest(coalesce(cycles_completed, 0), $3) >= cycles then null
              when frequency = 1 then (current_date + interval '7 days')::date
              when frequency = 2 then (current_date + interval '14 days')::date
              when frequency = 3 then (current_date + interval '1 month')::date
              when frequency = 4 then (current_date + interval '3 months')::date
              when frequency = 5 then (current_date + interval '6 months')::date
              when frequency = 6 then (current_date + interval '1 year')::date
              else next_billing_date
            end,
            last_error = null,
            updated_at = now()
          where id = $1
          `,
          [
            intent.recurring_giving_id,
            payfastToken || null,
            cycleNo,
            provider,
            paystackAuthorization?.authorizationCode || null,
            paystackAuthorization?.email || normalize(intent.payer_email) || null,
            paystackAuthorization?.signature || null,
            providerRef || intent.m_payment_id || null,
          ]
        );
      }

      if (intent.save_card_requested && payfastToken) {
        const email = normalize(intent.payer_email || privateMemberForIntent?.email);
        const phone = normalize(intent.payer_phone || privateMemberForIntent?.phone || intent.member_phone);
        if (email || phone) {
          await t.none(
            `
            update members
            set
              payfast_adhoc_token = nullif($3, ''),
              payfast_adhoc_token_created_at = case
                when nullif($3, '') is null then payfast_adhoc_token_created_at
                when coalesce(payfast_adhoc_token,'') <> $3 then now()
                else payfast_adhoc_token_created_at
              end,
              payfast_adhoc_token_revoked_at = null,
              updated_at = now()
            where
              ($1 <> '' and lower(email) = lower($1))
              or ($2 <> '' and phone = $2)
            `,
            [email, phone, payfastToken]
          );
        }
      }

      if (
        intent.save_card_requested &&
        provider === "paystack" &&
        paystackAuthorization?.reusable &&
        paystackAuthorization?.authorizationCode
      ) {
        const email = normalize(intent.payer_email || privateMemberForIntent?.email || paystackAuthorization.email);
        const phone = normalize(intent.payer_phone || privateMemberForIntent?.phone || intent.member_phone);
        if (email || phone) {
          await t.none(
            `
            with target_member as (
              select m.id
              from members m
              where ($1 <> '' and lower(m.email) = lower($1))
                 or ($2 <> '' and m.phone = $2)
              order by m.updated_at desc nulls last
              limit 1
            )
            update members m
            set
              paystack_authorization_code = nullif($3, ''),
              paystack_authorization_email = nullif($4, ''),
              paystack_authorization_signature = case
                when nullif($5, '') is null then null
                when exists (
                  select 1
                  from members existing
                  where existing.paystack_authorization_signature = $5
                    and existing.id <> m.id
                ) then m.paystack_authorization_signature
                else nullif($5, '')
              end,
              paystack_card_type = nullif($6, ''),
              paystack_card_brand = nullif($7, ''),
              paystack_card_last4 = nullif($8, ''),
              paystack_card_exp_month = nullif($9, ''),
              paystack_card_exp_year = nullif($10, ''),
              paystack_authorization_created_at = case
                when nullif($3, '') is null then paystack_authorization_created_at
                when coalesce(paystack_authorization_code,'') <> $3 then now()
                else paystack_authorization_created_at
              end,
              paystack_authorization_revoked_at = null,
              updated_at = now()
            from target_member tm
            where m.id = tm.id
            `,
            [
              email,
              phone,
              paystackAuthorization.authorizationCode,
              paystackAuthorization.email || email,
              paystackAuthorization.signature || null,
              paystackAuthorization.cardType || null,
              paystackAuthorization.brand || null,
              paystackAuthorization.last4 || null,
              paystackAuthorization.expMonth || null,
              paystackAuthorization.expYear || null,
            ]
          );
          try {
            await t.none(
              `
              with target_member as (
                select m.id
                from members m
                where ($1 <> '' and lower(m.email) = lower($1))
                   or ($2 <> '' and m.phone = $2)
                order by m.updated_at desc nulls last
                limit 1
              ),
              updated_by_signature as (
                update member_payment_methods p
                set
                  member_id = tm.id,
                  authorization_code = nullif($3, ''),
                  authorization_email = nullif($4, ''),
                  card_type = nullif($6, ''),
                  card_brand = nullif($7, ''),
                  card_last4 = nullif($8, ''),
                  card_exp_month = nullif($9, ''),
                  card_exp_year = nullif($10, ''),
                  is_default = true,
                  revoked_at = null,
                  updated_at = now()
                from target_member tm
                where nullif($5, '') is not null
                  and p.provider = 'paystack'
                  and p.authorization_signature = $5
                returning p.id
              ),
              updated_by_member_auth as (
                update member_payment_methods p
                set
                  authorization_email = nullif($4, ''),
                  authorization_signature = coalesce(nullif($5, ''), p.authorization_signature),
                  card_type = nullif($6, ''),
                  card_brand = nullif($7, ''),
                  card_last4 = nullif($8, ''),
                  card_exp_month = nullif($9, ''),
                  card_exp_year = nullif($10, ''),
                  is_default = true,
                  revoked_at = null,
                  updated_at = now()
                from target_member tm
                where not exists (select 1 from updated_by_signature)
                  and nullif($3, '') is not null
                  and p.member_id = tm.id
                  and p.provider = 'paystack'
                  and p.authorization_code = $3
                returning p.id
              )
              insert into member_payment_methods (
                member_id,
                provider,
                authorization_code,
                authorization_email,
                authorization_signature,
                card_type,
                card_brand,
                card_last4,
                card_exp_month,
                card_exp_year,
                is_default,
                revoked_at,
                updated_at
              )
              select
                tm.id,
                'paystack',
                nullif($3, ''),
                nullif($4, ''),
                nullif($5, ''),
                nullif($6, ''),
                nullif($7, ''),
                nullif($8, ''),
                nullif($9, ''),
                nullif($10, ''),
                true,
                null,
                now()
              from target_member tm
              where not exists (select 1 from updated_by_signature)
                and not exists (select 1 from updated_by_member_auth)
              on conflict (provider, authorization_signature)
              where authorization_signature is not null and authorization_signature <> ''
              do update set
                member_id = excluded.member_id,
                authorization_code = excluded.authorization_code,
                authorization_email = excluded.authorization_email,
                card_type = excluded.card_type,
                card_brand = excluded.card_brand,
                card_last4 = excluded.card_last4,
                card_exp_month = excluded.card_exp_month,
                card_exp_year = excluded.card_exp_year,
                is_default = true,
                revoked_at = null,
                updated_at = now()
              `,
              [
                email,
                phone,
                paystackAuthorization.authorizationCode,
                paystackAuthorization.email || email,
                paystackAuthorization.signature || null,
                paystackAuthorization.cardType || null,
                paystackAuthorization.brand || null,
                paystackAuthorization.last4 || null,
                paystackAuthorization.expMonth || null,
                paystackAuthorization.expYear || null,
              ]
            );
            await t.none(
              `
              update member_payment_methods
              set is_default = false, updated_at = now()
              where provider = 'paystack'
                and revoked_at is null
                and authorization_code <> $3
                and member_id in (
                  select id
                  from members
                  where ($1 <> '' and lower(email) = lower($1))
                     or ($2 <> '' and phone = $2)
                )
              `,
              [email, phone, paystackAuthorization.authorizationCode]
            );
          } catch (methodErr) {
            if (methodErr?.code === "23505") {
              console.warn("[payment-events] saved Paystack card upsert skipped after unique conflict", {
                intentId: intent.id,
                constraint: methodErr?.constraint || null,
              });
            } else if (methodErr?.code !== "42P01" && methodErr?.code !== "42703") {
              throw methodErr;
            }
          }
        }
      }

      let ticketOutcome = null;
      try {
        ticketOutcome = await finalizeEventTicketFromPaidIntentTx(t, intent, payloadParams, providerRef);
      } catch (ticketErr) {
        console.error("[payment-events] event ticket finalize failed", ticketErr?.message || ticketErr);
      }

      // Project shop: flip the order to PAID and take stock when this intent carries one.
      try {
        const intentMeta = parseJsonObject(intent?.metadata);
        const shopOrderId = normalize(intentMeta?.shopOrderId);
        if (UUID_REGEX.test(shopOrderId)) {
          const orderRow = await t.oneOrNone(
            `
            update project_orders
            set status = 'PAID', payment_intent_id = $2, updated_at = now()
            where id = $1 and status = 'PENDING_PAYMENT'
            returning id, item_id as "itemId", variant_key as "variantKey", quantity
            `,
            [shopOrderId, intent.id]
          );
          if (orderRow?.itemId && orderRow.variantKey) {
            await t.none(
              `
              update project_items
              set variants = (
                select coalesce(jsonb_agg(
                  case
                    when v->>'key' = $2 and (v->>'stock') is not null
                    then jsonb_set(v, '{stock}', to_jsonb(greatest((v->>'stock')::int - $3::int, 0)))
                    else v
                  end
                ), '[]'::jsonb)
                from jsonb_array_elements(variants) v
              ),
              updated_at = now()
              where id = $1
              `,
              [orderRow.itemId, orderRow.variantKey, Number(orderRow.quantity || 1)]
            );
          }
        }
      } catch (shopErr) {
        if (shopErr?.code !== "42P01" && shopErr?.code !== "42703") {
          console.error("[payment-events] project shop order finalize failed", shopErr?.message || shopErr);
        }
      }

      const result = {
        ok: true,
        idempotent: false,
        intentId: intent.id,
        status: "PAID",
        paymentEventId: eventRow.paymentEventId,
        createdTransactionId: createdTransactionId || null,
      };

      if (ticketOutcome?.buyerNotification) {
        result.extraNotifications = [ticketOutcome.buyerNotification];
      }
      if (ticketOutcome?.email) {
        result.emails = [ticketOutcome.email];
      }
      if (ticketOutcome?.ticketMessage) {
        result.messages = [ticketOutcome.ticketMessage];
      }
      if (ticketOutcome?.registrationKind) {
        result.ticketRegistration = {
          kind: ticketOutcome.registrationKind,
          id: ticketOutcome.registrationId,
          alreadyRegistered: ticketOutcome.alreadyRegistered === true,
        };
      }
      if (ticketOutcome?.ticket) {
        result.ticket = ticketOutcome.ticket;
      }

      const isEventTicketPayment =
        normalize(intent.source || parseEventTicketNote(intent.notes).source).toUpperCase() === CHURCH_EVENT_TICKET_SOURCE;
      if (createdTransactionId && !isGrowthSubscription && !isEventTicketPayment) {
        const member =
          privateMemberForIntent ||
          (await findMemberByContactTx(t, intent.church_id, {
            email: intent.payer_email,
            phone: intent.payer_phone || intent.member_phone,
          }));
        const fund = await t.oneOrNone("select name from funds where id=$1", [transactionFundId]);
        const church = await t.oneOrNone("select name from churches where id=$1", [intent.church_id]);
        const amountValue = toCurrencyNumber(intent.amount || 0);
        const amountText = moneyLabel(amountValue);
        const fundName = normalize(fund?.name) || "your church fund";
        const churchName = normalize(church?.name) || "your church";
        if (member?.id) {
          result.extraNotifications = [
            ...(result.extraNotifications || []),
            {
              memberId: member.id,
              churchId: intent.church_id,
              type: "GIVING_CONFIRMED",
              title: "Giving confirmed",
              body: `Your ${providerDisplayName} gift of ${amountText} to ${fundName} was confirmed.`,
              data: {
                paymentIntentId: intent.id,
                transactionId: createdTransactionId,
                reference: intent.m_payment_id,
                churchId: intent.church_id,
                fundId: transactionFundId,
                amount: amountValue,
                amountLabel: amountText,
                churchName,
                fundName,
                provider,
                source: intent.source || null,
                senderType: "payment",
                senderName: "ChurPay",
              },
              sendPush: true,
              sendWhatsApp: false,
            },
          ];
          result.messages = [
            ...(result.messages || []),
            {
              churchId: intent.church_id,
              memberPk: member.id,
              templateKey: "giving_receipt",
              vars: {
                firstName: firstName(member.fullName || transactionPayerName || intent.payer_name || intent.member_name),
                churchName,
                amount: amountText,
                fundName,
                reference: normalize(intent.m_payment_id),
                provider: providerDisplayName,
              },
              preferredChannels: ["WHATSAPP"],
              title: "Giving confirmed",
              body: `${churchName} received your gift of ${amountText}. Thank you.`,
            },
          ];
        } else if (transactionPayerPhone) {
          result.messages = [
            ...(result.messages || []),
            {
              churchId: intent.church_id,
              toPhone: transactionPayerPhone,
              templateKey: "giving_receipt",
              vars: {
                firstName: firstName(transactionPayerName || intent.payer_name || intent.member_name),
                churchName,
                amount: amountText,
                fundName,
                reference: normalize(intent.m_payment_id),
                provider: providerDisplayName,
              },
              preferredChannels: ["WHATSAPP"],
              title: "Giving confirmed",
              body: `${churchName} received your gift of ${amountText}. Thank you.`,
            },
          ];
        }
      }

      // "Someone gave for you" is for a giving link paid by someone else. A card-machine gift stores the giver as the
      // on-behalf member too, so the giver must not also be told that someone gave for them (founder test 2026-11-10).
      const gaveForThemselves =
        Boolean(privateMemberForIntent?.id) && String(privateMemberForIntent.id) === String(intent.on_behalf_of_member_id || "");
      if (createdTransactionId && intent.on_behalf_of_member_id && !gaveForThemselves) {
        const fund = await t.oneOrNone("select name from funds where id=$1", [transactionFundId]);
        const amountValue = toCurrencyNumber(intent.amount || 0);
        const payerName = normalize(transactionPayerName) || "Someone";
        const fundName = isEventTicketPayment ? "Tickets" : normalize(fund?.name) || "a fund";
        result.requesterNotification = {
          memberId: intent.on_behalf_of_member_id,
          type: isEventTicketPayment ? "EVENT_TICKET_PAID" : "GIVING_LINK_PAID",
          title: isEventTicketPayment ? "Event ticket paid" : "Someone gave for you",
          body: isEventTicketPayment
            ? `${payerName} bought an event ticket for R ${amountValue.toFixed(2)}.`
            : `${payerName} gave R ${amountValue.toFixed(2)} to ${fundName}.`,
          data: {
            paymentIntentId: intent.id,
            transactionId: createdTransactionId,
            reference: intent.m_payment_id,
            churchId: intent.church_id,
            fundId: transactionFundId,
            amount: amountValue,
            source: intent.source || null,
          },
        };
      }

      if (createdTransactionId) {
        const staff = await listChurchStaffMembers(intent.church_id);
        if (staff.length) {
          const fund = await t.oneOrNone("select name from funds where id=$1", [transactionFundId]);
          const amountValue = toCurrencyNumber(intent.amount || 0);
          const payerName = normalize(transactionPayerName) || "Someone";
          const fundName = isEventTicketPayment ? "Tickets" : normalize(fund?.name) || "a fund";
          const payerType = normalize(transactionPayerType || "member").toLowerCase();

          result.staffNotifications = staff.map((staffMember) => ({
            memberId: staffMember.id,
            type: isEventTicketPayment ? "EVENT_TICKET_SOLD" : "GIVING_RECEIVED",
            title: isEventTicketPayment ? "Event ticket sold" : "New giving received",
            body: isEventTicketPayment
              ? `${payerName} bought an event ticket for R ${amountValue.toFixed(2)}.`
              : `${payerName} gave R ${amountValue.toFixed(2)} to ${fundName}.`,
            data: {
              paymentIntentId: intent.id,
              transactionId: createdTransactionId,
              reference: intent.m_payment_id,
              churchId: intent.church_id,
              fundId: transactionFundId,
              amount: amountValue,
              payerType,
              provider,
              source: intent.source || null,
            },
          }));
        }
      }

      // ── Payment success notification email ──
      if (createdTransactionId && !isGrowthSubscription && !isEventTicketPayment) {
        try {
          const memberEmail = normalize(intent.payer_email || privateMemberForIntent?.email);
          const memberName = normalize(privateMemberForIntent?.fullName || intent.payer_name || intent.member_name);
          const memberId = intent.on_behalf_of_member_id || null;
          const fund = await t.oneOrNone("select name from funds where id=$1", [transactionFundId]);
          const church = await t.oneOrNone("select name from churches where id=$1", [intent.church_id]);
          const emailPayload = await sendPaymentSuccessNotification(db, {
            memberId,
            memberEmail,
            memberName,
            amount: toCurrencyNumber(intent.amount || 0),
            fundName: normalize(fund?.name),
            churchName: normalize(church?.name),
            provider: providerDisplayName,
            reference: normalize(intent.m_payment_id),
            createdAt: new Date().toISOString(),
          });
          if (emailPayload) {
            const superAdminCopies = buildSuperAdminPaymentSuccessNotifications({
              giverEmail: emailPayload.to,
              memberName,
              memberEmail,
              amount: toCurrencyNumber(intent.amount || 0),
              fundName: normalize(fund?.name),
              churchName: normalize(church?.name),
              provider: providerDisplayName,
              reference: normalize(intent.m_payment_id),
              createdAt: new Date().toISOString(),
            });
            result.emails = [...(result.emails || []), emailPayload, ...superAdminCopies];
          }
          // the church is emailed for every gift, also when the giver has no email and when the gift is anonymous
          const churchCopies = await buildChurchGiftNotifications(db, {
            churchId: intent.church_id,
            giverEmail: memberEmail,
            churchName: normalize(church?.name),
            amount: toCurrencyNumber(intent.amount || 0),
            fundName: normalize(fund?.name),
            payerName: normalize(transactionPayerName),
            anonymous: isAnonymousIntent,
            provider: providerDisplayName,
            reference: normalize(intent.m_payment_id),
            createdAt: new Date().toISOString(),
          }).catch((err) => { console.error("[payment-events] church gift email failed", err?.message || err); return []; });
          if (churchCopies.length) result.emails = [...(result.emails || []), ...churchCopies];
        } catch (emailErr) {
          console.error("[payment-events] giving receipt email failed", emailErr?.message || emailErr);
        }
      }

      return result;
    }

    if (normalizedStatus === "FAILED") {
      await t.none(
        `
        update payment_intents
        set
          status='FAILED',
          provider=$5,
          provider_payment_id=$2,
          provider_intent_ref = coalesce(provider_intent_ref, nullif($3, '')),
          metadata = coalesce(metadata, '{}'::jsonb) || $4::jsonb,
          updated_at=now()
        where id=$1 and coalesce(status,'') <> 'PAID'
        `,
        [
          intent.id,
          providerRef,
          mPaymentId,
          JSON.stringify({ webhookSource: provider, providerEventId: event.providerEventId || null }),
          provider,
        ]
      );
      if (isGrowthSubscription && !intent?.metadata?.subscriptionRecovery) {
        await applySubscriptionPaymentEvent({
          churchId: intent.church_id,
          eventType: "PAYMENT_FAILED",
          planCode,
          provider,
          providerPaymentId: providerRef || intent.id,
          providerSubscriptionId: paystackSubscriptionCode || payfastToken || null,
          eventKey: buildSubscriptionEventKey({
            eventType: "PAYMENT_FAILED",
            providerPaymentId: providerRef,
            paymentIntentId: intent.id,
            churchId: intent.church_id,
          }),
          payload: {
            mPaymentId,
            pfPaymentId: providerRef,
            paystackSubscriptionCode: paystackSubscriptionCode || null,
            customStr2: payloadParams?.custom_str2 || null,
          },
          actorType: "SYSTEM",
          actorId: null,
        });
      }
      if (intent.recurring_giving_id) {
        await t.none(
          `
          update recurring_givings
          set
            payfast_token = coalesce(payfast_token, nullif($2, '')),
            status = case
              when coalesce(cycles_completed, 0) > 0 then status
              else 'FAILED'
            end,
            updated_at = now()
          where id = $1
          `,
          [intent.recurring_giving_id, payfastToken || null]
        );
      }
      const failedResult = {
        ok: true,
        idempotent: false,
        intentId: intent.id,
        status: "FAILED",
        paymentEventId: eventRow.paymentEventId,
      };

      // ── Payment failed notification email ──
      if (!isGrowthSubscription) {
        try {
          const memberEmail = normalize(intent.payer_email);
          const memberName = normalize(intent.payer_name || intent.member_name);
          const memberId = intent.on_behalf_of_member_id || null;
          const fund = await t.oneOrNone("select name from funds where id=$1", [intent.fund_id]);
          const church = await t.oneOrNone("select name from churches where id=$1", [intent.church_id]);
          const emailPayload = await sendPaymentFailedNotification(db, {
            memberId,
            memberEmail,
            memberName,
            amount: toCurrencyNumber(intent.amount || 0),
            fundName: normalize(fund?.name),
            churchName: normalize(church?.name),
            provider: providerDisplayName,
            reason: "Payment could not be completed",
            createdAt: new Date().toISOString(),
          });
          if (emailPayload) {
            failedResult.emails = [emailPayload];
          }
        } catch (emailErr) {
          console.error("[payment-events] failed notification email error", emailErr?.message || emailErr);
        }
      }

      return failedResult;
    }

    if (normalizedStatus === "CANCELLED") {
      await t.none(
        `
        update payment_intents
        set
          status='CANCELLED',
          provider=$5,
          provider_payment_id=$2,
          provider_intent_ref = coalesce(provider_intent_ref, nullif($3, '')),
          metadata = coalesce(metadata, '{}'::jsonb) || $4::jsonb,
          updated_at=now()
        where id=$1 and coalesce(status,'') <> 'PAID'
        `,
        [
          intent.id,
          providerRef,
          mPaymentId,
          JSON.stringify({ webhookSource: provider, providerEventId: event.providerEventId || null }),
          provider,
        ]
      );
      if (isGrowthSubscription && !intent?.metadata?.subscriptionRecovery) {
        await applySubscriptionPaymentEvent({
          churchId: intent.church_id,
          eventType: "CANCELED",
          planCode,
          provider,
          providerPaymentId: providerRef || intent.id,
          providerSubscriptionId: paystackSubscriptionCode || payfastToken || null,
          eventKey: buildSubscriptionEventKey({
            eventType: "CANCELED",
            providerPaymentId: providerRef,
            paymentIntentId: intent.id,
            churchId: intent.church_id,
          }),
          payload: {
            mPaymentId,
            pfPaymentId: providerRef,
            paystackSubscriptionCode: paystackSubscriptionCode || null,
            customStr2: payloadParams?.custom_str2 || null,
          },
          actorType: "SYSTEM",
          actorId: null,
        });
      }
      if (intent.recurring_giving_id) {
        await t.none(
          `
          update recurring_givings
          set status='CANCELLED', cancelled_at=coalesce(cancelled_at, now()), updated_at=now()
          where id = $1 and status <> 'COMPLETED'
          `,
          [intent.recurring_giving_id]
        );
      }
      return {
        ok: true,
        idempotent: false,
        intentId: intent.id,
        status: "CANCELLED",
        paymentEventId: eventRow.paymentEventId,
      };
    }

    await t.none("update payment_intents set updated_at=now() where id=$1", [intent.id]);
    return {
      ok: true,
      idempotent: false,
      intentId: intent.id,
      status: normalizedStatus,
      paymentEventId: eventRow.paymentEventId,
    };
  });

  await sendPostCommitNotifications(txResult);
  return txResult;
}

export default applyPaymentEvent;
