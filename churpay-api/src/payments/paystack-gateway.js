import crypto from "node:crypto";
import { applyPaystackMessagePackEvent, MESSAGE_PACK_REFERENCE_PREFIX } from "../message-packs.js";
import { applyPaystackAddonEvent, ADDON_CARD_REFERENCE_PREFIX } from "../purchase-billing.js";
import { db } from "../db.js";
import {
  paystackAllowMainAccountSettlement,
  hasPaystackSecretKey,
  paystackMode,
  paystackFeeBearer,
  recordIntentSettlementAccount,
  resolveBranchPaystackSubaccountForIntent,
  resolveChurchPaystackSubaccount,
  toPaystackSubunit,
} from "../paystack-church.js";
import { processPaystackTransferEvent } from "../payouts.js";
import { PaymentGateway, makeGatewayError, normalizeGatewayStatus } from "./payment-gateway.js";

const CHURPAY_GROWTH_SUBSCRIPTION_SOURCE = "CHURPAY_GROWTH_SUBSCRIPTION";

// A church paused by Churpay (its bank account cannot take money, as Raise Tabernacle's frozen FNB account on 2026-10-25)
// tells the giver giving is paused; a church never connected keeps the setup message (founder 2026-10-26: 'yes change it').
export const GIVING_PAUSED_MESSAGE = "Giving to this church is paused for now. Please try again later.";
async function notConnectedError(churchId) {
  const row = churchId ? await db.oneOrNone("select paystack_last_connect_status as status from churches where id = $1", [churchId]).catch(() => null) : null;
  const paused = String(row?.status || "").toLowerCase() === "paused";
  const err = makeGatewayError(paused ? GIVING_PAUSED_MESSAGE : "Paystack is not connected for this church. Add a church subaccount first.", {
    code: "PAYSTACK_NOT_CONNECTED",
    statusCode: 503,
  });
  err.paused = paused;
  return err;
}

function normalize(value) {
  return String(value || "").trim();
}

function toCurrencyNumber(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function paystackSecretKey() {
  return normalize(process.env.PAYSTACK_SECRET_KEY);
}

function paystackApiBase() {
  return normalize(process.env.PAYSTACK_API_BASE_URL) || "https://api.paystack.co";
}

function makeGatewayPublicError(message, { code = "PAYSTACK_WEBHOOK_INVALID", statusCode = 400 } = {}) {
  const err = makeGatewayError(message, { code, statusCode });
  err.publicMessage = message;
  return err;
}

function mapPaystackStatus(data = {}) {
  const status = normalize(data?.status).toLowerCase();
  if (status === "success") return { status: "paid", type: "PAYMENT_COMPLETED" };
  if (status === "failed") return { status: "failed", type: "PAYMENT_FAILED" };
  if (status === "abandoned") return { status: "cancelled", type: "PAYMENT_CANCELLED" };
  return { status: "pending", type: "PAYMENT_UPDATED" };
}

function normalizeMetadataKey(value) {
  return normalize(value).toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "");
}

function metadataCustomField(metadata = {}, keys = []) {
  const wanted = new Set(keys.map(normalizeMetadataKey).filter(Boolean));
  const fields = Array.isArray(metadata?.custom_fields) ? metadata.custom_fields : [];
  for (const field of fields) {
    if (!field || typeof field !== "object") continue;
    const names = [field.variable_name, field.display_name, field.name, field.label].map(normalizeMetadataKey);
    if (names.some((name) => wanted.has(name))) return normalize(field.value);
  }
  return "";
}

function metadataValue(metadata = {}, keys = []) {
  for (const key of keys) {
    const raw = metadata?.[key];
    if (raw && typeof raw === "object") continue;
    const value = normalize(raw);
    if (value) return value;
  }
  return metadataCustomField(metadata, keys);
}

function paystackPlanCodeFromData(data = {}, metadata = {}) {
  const explicit = normalize(metadataValue(metadata, ["planCode", "plan_code"])).toUpperCase();
  if (explicit) return explicit;
  const plan = data?.plan && typeof data.plan === "object" ? data.plan : {};
  const planText = normalize(
    [
      plan.name,
      plan.description,
      data?.description,
      metadata?.planName,
      metadata?.plan_name,
      metadataCustomField(metadata, ["Plan", "Plan name"]),
    ]
      .filter(Boolean)
      .join(" ")
  ).toLowerCase();
  const amountCents = Number(data?.amount ?? plan?.amount);
  if (planText.includes("church+") || planText.includes("church plus")) {
    return planText.includes("annual") || amountCents >= 1000000 ? "CHURCH_PLUS_ANNUAL" : "CHURCH_PLUS_MONTHLY";
  }
  if (planText.includes("growth") || [49900, 499900, 59900, 599900, 74900, 749900].includes(amountCents)) {
    return planText.includes("annual") || [499900, 599900, 749900].includes(amountCents) ? "GROWTH_ANNUAL" : "GROWTH_MONTHLY";
  }
  return "";
}

function isPaystackGrowthSubscriptionCharge(data = {}, metadata = {}) {
  const source = normalize(metadataValue(metadata, ["source", "type"])).toUpperCase();
  if (source === CHURPAY_GROWTH_SUBSCRIPTION_SOURCE) return true;
  if (paystackPlanCodeFromData(data, metadata)) return true;
  const invoiceAction = normalize(metadata?.invoice_action || metadata?.invoiceAction).toLowerCase();
  return invoiceAction === "update" && !!metadataValue(metadata, ["churchId", "church_id", "Church ID"]);
}

function parseOccurredAt(data = {}) {
  const raw = normalize(data?.paid_at || data?.paidAt || data?.created_at || data?.createdAt);
  const ms = raw ? Date.parse(raw) : NaN;
  if (Number.isFinite(ms)) return new Date(ms).toISOString();
  return new Date().toISOString();
}

function buildPaystackPaymentEvent({ payload = {}, data = {}, intent = null, providerEventPrefix = "paystack.event" } = {}) {
  const reference = normalize(data.reference || data?.metadata?.providerIntentRef || intent?.m_payment_id || intent?.provider_intent_ref);
  if (!reference) {
    throw makeGatewayPublicError("missing payment reference", { code: "PAYSTACK_REFERENCE_MISSING", statusCode: 400 });
  }

  const mapped = mapPaystackStatus(data);
  const providerRef = normalize(data.id || data.gateway_response || data.reference) || null;
  const amountGross = Number.isFinite(Number(data.amount)) ? toCurrencyNumber(Number(data.amount) / 100) : null;
  const feeAmount = Number.isFinite(Number(data.fees)) ? toCurrencyNumber(Number(data.fees) / 100) : 0;
  const metadata = data.metadata && typeof data.metadata === "object" ? data.metadata : {};
  const hostedGrowthCharge = !intent && isPaystackGrowthSubscriptionCharge(data, metadata);
  const churchId = normalize(
    intent?.church_id || metadataValue(metadata, ["churchId", "church_id", "Church ID"])
  );
  if (!churchId) {
    throw makeGatewayPublicError("missing church context", { code: "PAYSTACK_CHURCH_CONTEXT_MISSING", statusCode: 400 });
  }

  const rawParams = {
    ...data,
    m_payment_id: reference,
    amount_gross: amountGross,
    amount_fee: feeAmount,
    currency: normalize(data.currency || intent?.currency || "ZAR").toUpperCase() || "ZAR",
    payment_status: mapped.status === "paid" ? "COMPLETE" : mapped.status.toUpperCase(),
  };

  const providerEventId = [providerEventPrefix, normalize(payload?.event), reference, normalize(data.status)]
    .filter(Boolean)
    .join(":");

  return {
    provider: "paystack",
    providerEventId: providerEventId || `paystack.event:${reference}`,
    type: mapped.type,
    intentId: intent?.id || null,
    providerRef,
    providerIntentRef: reference,
    status: mapped.status,
    amount: amountGross,
    currency: rawParams.currency,
    churchId,
    source: normalize(intent?.source || metadata.source || (hostedGrowthCharge ? CHURPAY_GROWTH_SUBSCRIPTION_SOURCE : "")).toUpperCase() || null,
    metadata: {
      rawParams,
      intentSnapshot: intent || null,
      paystackEvent: normalize(payload?.event),
      paystackMetadata: metadata,
      planCode: paystackPlanCodeFromData(data, metadata) || null,
    },
    occurredAt: parseOccurredAt(data),
    payload: rawParams,
  };
}

function extractPaystackSubscriptionCode(data = {}) {
  const subscription = data?.subscription && typeof data.subscription === "object" ? data.subscription : {};
  const invoice = data?.invoice && typeof data.invoice === "object" ? data.invoice : {};
  const invoiceSubscription = invoice?.subscription && typeof invoice.subscription === "object" ? invoice.subscription : {};
  return normalize(
    subscription.subscription_code ||
      subscription.subscriptionCode ||
      data.subscription_code ||
      data.subscriptionCode ||
      invoiceSubscription.subscription_code ||
      invoiceSubscription.subscriptionCode
  );
}

function mapPaystackSubscriptionEventType(eventName, data = {}) {
  const key = normalize(eventName).toLowerCase();
  const status = normalize(data?.status).toLowerCase();
  if (key === "invoice.payment_failed" || status === "failed") return "PAYMENT_FAILED";
  if (key === "subscription.disable" || key === "subscription.not_renew" || status === "cancelled" || status === "canceled") return "CANCELED";
  if (key === "charge.success" || key === "invoice.update" || status === "success") return "PAYMENT_OK";
  return "";
}

async function resolvePaystackSubscriptionChurch(subscriptionCode) {
  const code = normalize(subscriptionCode);
  if (!code) return null;
  return db.oneOrNone(
    `
    select
      church_id as "churchId",
      plan_code as "planCode",
      provider_subscription_id as "providerSubscriptionId"
    from church_subscriptions
    where provider = 'paystack'
      and provider_subscription_id = $1
    limit 1
    `,
    [code]
  );
}

async function buildPaystackSubscriptionLifecycleEvent({ payload = {}, data = {} } = {}) {
  const eventName = normalize(payload?.event);
  const subscriptionCode = extractPaystackSubscriptionCode(data);
  const metadata = data?.metadata && typeof data.metadata === "object" ? data.metadata : {};
  const mappedEventType = mapPaystackSubscriptionEventType(eventName, data);
  const planCode = paystackPlanCodeFromData(data, metadata);
  if (!mappedEventType || (!subscriptionCode && !planCode)) return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "unsupported_subscription_event" };

  const row = subscriptionCode ? await resolvePaystackSubscriptionChurch(subscriptionCode) : null;
  // a subscription the church no longer uses (replaced when extra branches changed its price) must never cancel
  // the church's plan when Paystack reports it switched off
  if (mappedEventType === "CANCELED" && subscriptionCode && !row) {
    return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "subscription_not_current", providerSubscriptionId: subscriptionCode };
  }
  const churchId = normalize(metadataValue(metadata, ["churchId", "church_id", "Church ID"]) || row?.churchId);
  if (!churchId) {
    return {
      kind: "IGNORED_WEBHOOK",
      provider: "paystack",
      reason: "subscription_church_not_found",
      providerSubscriptionId: subscriptionCode,
    };
  }

  const amountCents = Number.isFinite(Number(data?.amount)) ? Math.trunc(Number(data.amount)) : null;
  const providerPaymentId = normalize(data?.transaction?.reference || data?.reference || data?.id || payload?.event) || null;
  return {
    kind: "CHURCH_SUBSCRIPTION_EVENT",
    provider: "paystack",
    eventType: mappedEventType,
    churchId,
    planCode: normalize(planCode || row?.planCode || null),
    providerPaymentId,
    providerSubscriptionId: subscriptionCode,
    eventKey: ["paystack", eventName || "subscription", subscriptionCode, providerPaymentId || normalize(data?.status)].filter(Boolean).join(":"),
    amountCents,
    currency: normalize(data?.currency || "ZAR").toUpperCase() || "ZAR",
    payload,
  };
}

function uniqueNormalized(values = []) {
  return Array.from(new Set(values.map(normalize).filter(Boolean)));
}

function collectPaystackRefundReferences(data = {}) {
  const transaction = data?.transaction && typeof data.transaction === "object" ? data.transaction : {};
  const metadata = data?.metadata && typeof data.metadata === "object" ? data.metadata : {};
  return {
    refundRefs: uniqueNormalized([
      data.id,
      data.refund_id,
      data.refundId,
      data.reference,
      data.refund_reference,
      data.refundReference,
      data.refund_code,
      data.refundCode,
    ]),
    transactionRefs: uniqueNormalized([
      data.reference,
      data.transaction_reference,
      data.transactionReference,
      transaction.reference,
      transaction.gateway_reference,
      transaction.gatewayReference,
      transaction.id,
      typeof data.transaction === "object" ? "" : data.transaction,
      metadata.providerIntentRef,
      metadata.payment_reference,
      metadata.reference,
    ]),
  };
}

function parsePaystackEventTimestamp(data = {}) {
  const raw = normalize(
    data.processed_at ||
      data.processedAt ||
      data.refunded_at ||
      data.refundedAt ||
      data.updated_at ||
      data.updatedAt ||
      data.created_at ||
      data.createdAt
  );
  const ms = raw ? Date.parse(raw) : NaN;
  return Number.isFinite(ms) ? new Date(ms).toISOString() : new Date().toISOString();
}

function mapPaystackRefundLifecycle(eventName, data = {}) {
  const key = normalize(eventName).toLowerCase();
  const rawStatus = normalize(data.status).toLowerCase();
  const statusText = `${key} ${rawStatus}`;
  const occurredAt = parsePaystackEventTimestamp(data);
  if (/\b(failed|failure|rejected|declined|cancelled|canceled)\b/.test(statusText)) {
    return { status: "FAILED", ok: false, rawStatus, occurredAt, failedAt: occurredAt };
  }
  if (/\b(success|successful|processed|completed|complete|refunded)\b/.test(statusText)) {
    return { status: "PROCESSED", ok: true, rawStatus, occurredAt, processedAt: occurredAt };
  }
  return { status: "PENDING", ok: false, rawStatus, occurredAt };
}

function paystackRefundAmount(data = {}, fallback = null) {
  const value = Number(data.amount);
  if (Number.isFinite(value) && value > 0) return toCurrencyNumber(value / 100);
  const fallbackValue = Number(fallback);
  return Number.isFinite(fallbackValue) && fallbackValue > 0 ? toCurrencyNumber(fallbackValue) : null;
}

function paystackPayloadHash(payload = {}) {
  return crypto.createHash("sha256").update(JSON.stringify(payload || {})).digest("hex");
}

async function auditPaystackRefundEvent({ row, payload, refundRecord, eventName }) {
  try {
    await db.none(
      `
      insert into payment_events (
        intent_id,
        provider,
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
        $1::uuid,
        'paystack',
        $2,
        $3,
        $4,
        $5,
        $6::uuid,
        'refund_webhook',
        $7::jsonb,
        $8::jsonb,
        $9,
        $10::timestamptz
      )
      `,
      [
        row.id,
        eventName || "refund.updated",
        refundRecord.status || "PENDING",
        refundRecord.amount || null,
        refundRecord.currency || row.currency || "ZAR",
        row.churchId || null,
        JSON.stringify({ paystackEvent: eventName, data: payload?.data || {}, paymentIntentId: row.id }),
        JSON.stringify({ refund: refundRecord }),
        paystackPayloadHash(payload),
        refundRecord.statusUpdatedAt || refundRecord.processedAt || refundRecord.failedAt || new Date().toISOString(),
      ]
    );
  } catch (err) {
    console.warn("[paystack] refund webhook audit failed", err?.message || err);
  }
}

async function processPaystackRefundEvent({ payload = {}, eventName = "" } = {}) {
  const data = payload?.data && typeof payload.data === "object" ? payload.data : {};
  const { refundRefs, transactionRefs } = collectPaystackRefundReferences(data);
  if (!refundRefs.length && !transactionRefs.length) {
    return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "refund_reference_missing", eventName };
  }

  const rows = await db.manyOrNone(
    `
    select
      id,
      church_id as "churchId",
      currency,
      amount,
      m_payment_id as "mPaymentId",
      provider_intent_ref as "providerIntentRef",
      coalesce(metadata, '{}'::jsonb) as metadata
    from payment_intents
    where exists (
      select 1
      from unnest($1::text[]) as ref(value)
      where ref.value <> ''
        and (
          coalesce(metadata, '{}'::jsonb)->'refund'->>'refundId' = ref.value
          or coalesce(metadata, '{}'::jsonb)->'refund'->>'refundReference' = ref.value
          or coalesce(metadata, '{}'::jsonb)->'eventTicketRefund'->>'refundId' = ref.value
          or coalesce(metadata, '{}'::jsonb)->'eventTicketRefund'->>'refundReference' = ref.value
        )
    )
    or exists (
      select 1
      from unnest($2::text[]) as ref(value)
      where ref.value <> ''
        and (m_payment_id = ref.value or provider_intent_ref = ref.value)
    )
    limit 25
    `,
    [refundRefs, transactionRefs]
  );

  if (!rows.length) {
    return {
      kind: "IGNORED_WEBHOOK",
      provider: "paystack",
      reason: "refund_intent_not_found",
      eventName,
      refundRefs,
      transactionRefs,
    };
  }

  const lifecycle = mapPaystackRefundLifecycle(eventName, data);
  let updatedCount = 0;
  for (const row of rows) {
    const metadata = row.metadata && typeof row.metadata === "object" ? { ...row.metadata } : {};
    const keys = [];
    if (metadata.refund && typeof metadata.refund === "object") keys.push("refund");
    if (metadata.eventTicketRefund && typeof metadata.eventTicketRefund === "object") keys.push("eventTicketRefund");
    if (!keys.length) {
      const intentRefs = uniqueNormalized([row.mPaymentId, row.providerIntentRef]);
      if (transactionRefs.some((ref) => intentRefs.includes(ref))) keys.push("refund");
    }
    if (!keys.length) continue;

    let lastRecord = null;
    for (const key of keys) {
      const existing = metadata[key] && typeof metadata[key] === "object" ? metadata[key] : {};
      const amount = paystackRefundAmount(data, existing.amount || row.amount);
      const refundRecord = {
        ...existing,
        provider: "paystack",
        ok: lifecycle.ok,
        status: lifecycle.status,
        amount: amount ?? existing.amount ?? null,
        currency: normalize(data.currency || existing.currency || row.currency || "ZAR").toUpperCase() || "ZAR",
        refundId: normalize(data.id || data.refund_id || data.refundId || existing.refundId) || null,
        refundReference:
          normalize(data.reference || data.refund_reference || data.refundReference || data.transaction_reference || existing.refundReference) ||
          null,
        paystackRefundStatus: lifecycle.rawStatus || existing.paystackRefundStatus || null,
        statusUpdatedAt: lifecycle.occurredAt,
      };
      if (lifecycle.processedAt) {
        refundRecord.processedAt = lifecycle.processedAt;
        delete refundRecord.failedAt;
      }
      if (lifecycle.failedAt) {
        refundRecord.failedAt = lifecycle.failedAt;
        delete refundRecord.processedAt;
      }
      metadata[key] = refundRecord;
      lastRecord = refundRecord;
    }

    await db.none(
      `
      update payment_intents
      set metadata = $2::jsonb,
          updated_at = now()
      where id = $1::uuid
      `,
      [row.id, JSON.stringify(metadata)]
    );
    updatedCount += 1;
    if (lastRecord) await auditPaystackRefundEvent({ row, payload, refundRecord: lastRecord, eventName });
  }

  return {
    kind: "IGNORED_WEBHOOK",
    provider: "paystack",
    reason: "refund_event_recorded",
    eventName,
    matchedCount: rows.length,
    updatedCount,
    refundRefs,
    transactionRefs,
  };
}

// Paystack drops Google Pay from a checkout whose channel list does not name it (checked 2026-10-27: our list gave
// card + qr, the same list with "google_pay" gave card + qr + google_pay). It rides on the card, so it goes wherever card does.
function withGooglePay(channels) {
  return channels.includes("card") && !channels.includes("google_pay") ? [...channels, "google_pay"] : channels;
}

function paystackCheckoutChannels() {
  const configured = String(process.env.PAYSTACK_CHECKOUT_CHANNELS || "")
    .split(",")
    .map((item) => item.trim().toLowerCase())
    .filter(Boolean);
  if (configured.length) return withGooglePay(configured);
  return withGooglePay([
    "card",
    "apple_pay",
    "bank",
    "bank_transfer",
    "eft",
    "capitec_pay",
    "qr",
    "mobile_money",
    "ussd",
    "payattitude",
  ]);
}

function normalizePaystackChannels(value) {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => normalize(item).toLowerCase())
    .filter(Boolean);
}

/** The Paystack API with Churpay's own key (message packs call it directly: they are Churpay's sales, not a church's). */
export async function paystackApi(path, options = {}) {
  return paystackRequest(path, options);
}

async function paystackRequest(path, { method = "GET", body } = {}) {
  const secretKey = paystackSecretKey();
  if (!secretKey) {
    throw makeGatewayError("PAYSTACK_SECRET_KEY is not configured", {
      code: "PAYSTACK_SECRET_KEY_MISSING",
      statusCode: 500,
    });
  }

  const response = await fetch(`${paystackApiBase()}${path}`, {
    method,
    headers: {
      Authorization: `Bearer ${secretKey}`,
      "Content-Type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await response.text();
  let payload = null;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch (_err) {
    payload = { message: text };
  }

  if (!response.ok || payload?.status === false) {
    throw makeGatewayError(payload?.message || `Paystack request failed (${response.status})`, {
      code: "PAYSTACK_API_ERROR",
      statusCode: response.status || 502,
      details: payload,
    });
  }
  return payload;
}

export class PaystackGateway extends PaymentGateway {
  constructor(options = {}) {
    super();
    this.provider = "paystack";
    this.logger = options.logger || console;
  }

  async createIntent(input = {}) {
    const churchId = normalize(input.churchId);
    const amount = Number(input.amount);
    const currency = normalize(input.currency || "ZAR").toUpperCase() || "ZAR";
    const providerIntentRef = normalize(input.providerIntentRef || input.mPaymentId || input.intentId);
    const callbackUrl = normalize(input.returnUrl || input.callbackUrl);
    const payerEmail = normalize(input.payerEmail) || normalize(process.env.PAYSTACK_DEFAULT_CUSTOMER_EMAIL);
    const payerName = normalize(input.payerName);

    if (!hasPaystackSecretKey()) {
      throw makeGatewayError("PAYSTACK_SECRET_KEY is not configured", {
        code: "PAYSTACK_SECRET_KEY_MISSING",
        statusCode: 500,
      });
    }
    if (!churchId) {
      throw makeGatewayError("churchId is required", { code: "PAYSTACK_CHURCH_REQUIRED", statusCode: 400 });
    }
    if (!providerIntentRef) {
      throw makeGatewayError("providerIntentRef is required", { code: "PAYSTACK_INTENT_REF_REQUIRED", statusCode: 400 });
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      throw makeGatewayError("amount must be a positive number", { code: "PAYSTACK_AMOUNT_INVALID", statusCode: 400 });
    }
    if (!payerEmail) {
      throw makeGatewayError("Paystack requires a customer email address", {
        code: "PAYSTACK_EMAIL_REQUIRED",
        statusCode: 400,
      });
    }

    const useMainAccount = input.useMainAccount === true;
    // a gift to a branch that banks separately settles to the branch's own account (branches stage 3)
    const churchSubaccount = useMainAccount
      ? null
      : input.subaccountCode
        ? { subaccountCode: normalize(input.subaccountCode) }
        : (await resolveBranchPaystackSubaccountForIntent(providerIntentRef)) || (await resolveChurchPaystackSubaccount(churchId));
    if (churchSubaccount?.subaccountCode) await recordIntentSettlementAccount(providerIntentRef, churchSubaccount.subaccountCode);
    const allowMainAccountSettlement = Boolean(input.allowMainAccountSettlement || paystackAllowMainAccountSettlement());
    if (!churchSubaccount?.subaccountCode && !allowMainAccountSettlement) throw await notConnectedError(churchId);

    const metadata = {
      ...(input.metadata && typeof input.metadata === "object" ? input.metadata : {}),
      churchId,
      source: normalize(input.source).toUpperCase() || null,
      providerIntentRef,
      custom_fields: [
        { display_name: "Church ID", variable_name: "church_id", value: churchId },
        { display_name: "Payment Reference", variable_name: "payment_reference", value: providerIntentRef },
        normalize(input.metadata?.churchName) || normalize(input.churchName)
          ? {
              display_name: "Church",
              variable_name: "church",
              value: normalize(input.metadata?.churchName) || normalize(input.churchName),
            }
          : null,
        normalize(input.metadata?.fundName) || normalize(input.fundName)
          ? {
              display_name: "Fund",
              variable_name: "fund",
              value: normalize(input.metadata?.fundName) || normalize(input.fundName),
            }
          : null,
      ],
    };
    metadata.custom_fields = metadata.custom_fields.filter(Boolean);

    const channels = normalizePaystackChannels(input.channels);
    const body = {
      email: payerEmail,
      amount: toPaystackSubunit(amount),
      currency,
      reference: providerIntentRef,
      callback_url: callbackUrl || undefined,
      metadata,
      channels: channels.length ? channels : paystackCheckoutChannels(),
    };
    const hostedPlanCode = normalize(input.paystackPlanCode || input.planCode || input.plan);
    if (hostedPlanCode) body.plan = hostedPlanCode;

    if (payerName) body.name = payerName;
    if (churchSubaccount?.subaccountCode) {
      body.subaccount = churchSubaccount.subaccountCode;
      const transactionCharge = toPaystackSubunit(input.platformFeeAmount || input.metadata?.platformFeeAmount || 0);
      if (transactionCharge > 0) body.transaction_charge = transactionCharge;
      body.bearer = paystackFeeBearer();
    }

    const result = await paystackRequest("/transaction/initialize", { method: "POST", body });
    const data = result?.data || {};
    const authorizationUrl = normalize(data.authorization_url);
    if (!authorizationUrl) {
      throw makeGatewayError("Paystack did not return a checkout URL", {
        code: "PAYSTACK_CHECKOUT_URL_MISSING",
        statusCode: 502,
        details: result,
      });
    }

    return {
      ok: true,
      provider: this.provider,
      checkoutUrl: authorizationUrl,
      paymentUrl: authorizationUrl,
      amount,
      currency,
      providerIntentRef,
      providerRef: normalize(data.access_code) || null,
      credentialSource: churchSubaccount?.subaccountCode ? "church_subaccount" : "main_account",
      mode: paystackMode(),
      metadata: input.metadata || {},
    };
  }

  async getIntentStatus({ intentId } = {}) {
    const id = normalize(intentId);
    if (!id) {
      throw makeGatewayError("intentId is required", { code: "PAYMENT_INTENT_ID_REQUIRED", statusCode: 400 });
    }

    const row = await db.oneOrNone(
      `
      select
        id,
        provider,
        coalesce(provider_intent_ref, m_payment_id) as "providerIntentRef",
        provider_payment_id as "providerRef",
        status,
        church_id as "churchId",
        amount,
        currency,
        source,
        metadata,
        created_at as "createdAt",
        updated_at as "updatedAt"
      from payment_intents
      where id = $1
      limit 1
      `,
      [id]
    );

    if (!row) {
      throw makeGatewayError("Payment intent not found", { code: "PAYMENT_INTENT_NOT_FOUND", statusCode: 404 });
    }

    return {
      ok: true,
      provider: this.provider,
      intentId: row.id,
      providerIntentRef: row.providerIntentRef || null,
      providerRef: row.providerRef || null,
      status: normalizeGatewayStatus(row.status),
      churchId: row.churchId,
      source: row.source || null,
      amount: Number(row.amount || 0),
      currency: normalize(row.currency || "ZAR").toUpperCase(),
      metadata: row.metadata || null,
      createdAt: row.createdAt || null,
      updatedAt: row.updatedAt || null,
    };
  }

  async chargeAuthorization(input = {}) {
    const churchId = normalize(input.churchId);
    const amount = Number(input.amount);
    const currency = normalize(input.currency || "ZAR").toUpperCase() || "ZAR";
    const providerIntentRef = normalize(input.providerIntentRef || input.mPaymentId || input.intentId);
    const authorizationCode = normalize(input.authorizationCode || input.authorization_code);
    const payerEmail = normalize(input.payerEmail || input.email);

    if (!hasPaystackSecretKey()) {
      throw makeGatewayError("PAYSTACK_SECRET_KEY is not configured", {
        code: "PAYSTACK_SECRET_KEY_MISSING",
        statusCode: 500,
      });
    }
    if (!churchId) throw makeGatewayError("churchId is required", { code: "PAYSTACK_CHURCH_REQUIRED", statusCode: 400 });
    if (!providerIntentRef) {
      throw makeGatewayError("providerIntentRef is required", { code: "PAYSTACK_INTENT_REF_REQUIRED", statusCode: 400 });
    }
    if (!authorizationCode) {
      throw makeGatewayError("Paystack saved authorization is missing", { code: "PAYSTACK_AUTHORIZATION_REQUIRED", statusCode: 400 });
    }
    if (!payerEmail) {
      throw makeGatewayError("Paystack requires the saved authorization email", { code: "PAYSTACK_EMAIL_REQUIRED", statusCode: 400 });
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      throw makeGatewayError("amount must be a positive number", { code: "PAYSTACK_AMOUNT_INVALID", statusCode: 400 });
    }

    const useMainAccount = input.useMainAccount === true;
    // a gift to a branch that banks separately settles to the branch's own account (branches stage 3)
    const churchSubaccount = useMainAccount
      ? null
      : input.subaccountCode
        ? { subaccountCode: normalize(input.subaccountCode) }
        : (await resolveBranchPaystackSubaccountForIntent(providerIntentRef)) || (await resolveChurchPaystackSubaccount(churchId));
    if (churchSubaccount?.subaccountCode) await recordIntentSettlementAccount(providerIntentRef, churchSubaccount.subaccountCode);
    const allowMainAccountSettlement = Boolean(input.allowMainAccountSettlement || paystackAllowMainAccountSettlement());
    if (!churchSubaccount?.subaccountCode && !allowMainAccountSettlement) throw await notConnectedError(churchId);

    const metadata = {
      ...(input.metadata && typeof input.metadata === "object" ? input.metadata : {}),
      churchId,
      source: normalize(input.source).toUpperCase() || null,
      providerIntentRef,
    };
    if (input.cancelUrl) metadata.cancel_action = normalize(input.cancelUrl);

    const body = {
      authorization_code: authorizationCode,
      email: payerEmail,
      amount: toPaystackSubunit(amount),
      currency,
      reference: providerIntentRef,
      callback_url: normalize(input.returnUrl || input.callbackUrl) || undefined,
      metadata,
    };
    if (churchSubaccount?.subaccountCode) {
      body.subaccount = churchSubaccount.subaccountCode;
      const transactionCharge = toPaystackSubunit(input.platformFeeAmount || input.metadata?.platformFeeAmount || 0);
      if (transactionCharge > 0) body.transaction_charge = transactionCharge;
      body.bearer = paystackFeeBearer();
    }

    const result = await paystackRequest("/transaction/charge_authorization", { method: "POST", body });
    const data = result?.data || {};
    const authorizationUrl = normalize(data.authorization_url || data.url);

    return {
      ok: true,
      provider: this.provider,
      checkoutUrl: authorizationUrl || null,
      paymentUrl: authorizationUrl || null,
      amount,
      currency,
      providerIntentRef,
      providerRef: normalize(data.id || data.reference) || null,
      status: normalizeGatewayStatus(data.status),
      paused: data.paused === true,
      credentialSource: churchSubaccount?.subaccountCode ? "church_subaccount" : "main_account",
      mode: paystackMode(),
      raw: result,
      event: buildPaystackPaymentEvent({
        payload: { event: "charge.authorization", data },
        data,
        intent: input.intent || null,
        providerEventPrefix: "paystack.charge_authorization",
      }),
    };
  }

  async fetchSubscription({ subscriptionCode } = {}) {
    const code = normalize(subscriptionCode);
    if (!code) {
      throw makeGatewayError("Paystack subscription code is required", {
        code: "PAYSTACK_SUBSCRIPTION_CODE_REQUIRED",
        statusCode: 400,
      });
    }
    const result = await paystackRequest(`/subscription/${encodeURIComponent(code)}`);
    const data = result?.data && typeof result.data === "object" ? result.data : {};
    const authorization = data.authorization && typeof data.authorization === "object" ? data.authorization : {};
    const customer = data.customer && typeof data.customer === "object" ? data.customer : {};
    return {
      subscriptionCode: normalize(data.subscription_code || code),
      status: normalize(data.status).toLowerCase(),
      amountCents: Number.isFinite(Number(data.amount)) ? Math.trunc(Number(data.amount)) : null,
      currency: normalize(data.plan?.currency || data.currency || "ZAR").toUpperCase() || "ZAR",
      authorizationCode: normalize(authorization.authorization_code),
      customerEmail: normalize(customer.email),
      nextPaymentDate: normalize(data.next_payment_date) || null,
    };
  }

  async fetchPaymentFailureSummary({ reference } = {}) {
    if (!normalize(reference)) return null;
    const result = await paystackRequest(`/transaction/verify/${encodeURIComponent(normalize(reference))}`);
    const data = result?.data || {};
    return { status: normalize(data.status), amountCents: Number(data.amount), reason: normalize(data.gateway_response).slice(0, 1000) };
  }

  async verifyIntent({ intentId, providerIntentRef } = {}) {
    const id = normalize(intentId);
    const referenceInput = normalize(providerIntentRef);
    if (!id && !referenceInput) {
      throw makeGatewayError("intentId or providerIntentRef is required", {
        code: "PAYMENT_INTENT_REFERENCE_REQUIRED",
        statusCode: 400,
      });
    }

    const intent = await db.oneOrNone(
      `
      select *
      from payment_intents
      where ($1::uuid is not null and id = $1::uuid)
         or ($2::text <> '' and (m_payment_id = $2 or provider_intent_ref = $2))
      limit 1
      `,
      [id || null, referenceInput]
    );
    const reference = normalize(referenceInput || intent?.provider_intent_ref || intent?.m_payment_id);
    if (!intent || !reference) {
      throw makeGatewayError("Payment intent not found", { code: "PAYMENT_INTENT_NOT_FOUND", statusCode: 404 });
    }

    const result = await paystackRequest(`/transaction/verify/${encodeURIComponent(reference)}`);
    const data = result?.data || {};
    return buildPaystackPaymentEvent({
      payload: { event: "transaction.verify", data },
      data,
      intent,
      providerEventPrefix: "paystack.verify",
    });
  }

  async handleWebhook(input = {}) {
    const rawBody =
      typeof input.rawBody === "string"
        ? input.rawBody
        : Buffer.isBuffer(input.rawBody)
        ? input.rawBody.toString("utf8")
        : Buffer.isBuffer(input.body)
        ? input.body.toString("utf8")
        : typeof input.body === "string"
        ? input.body
        : "";
    const signature = normalize(input.headers?.["x-paystack-signature"] || input.headers?.["X-Paystack-Signature"]);
    if (!signature) {
      throw makeGatewayPublicError("missing signature", { code: "PAYSTACK_SIGNATURE_MISSING", statusCode: 400 });
    }
    const secretKey = paystackSecretKey();
    if (!secretKey) {
      throw makeGatewayPublicError("missing Paystack secret", { code: "PAYSTACK_SECRET_KEY_MISSING", statusCode: 500 });
    }
    const computed = crypto.createHmac("sha512", secretKey).update(rawBody).digest("hex");
    if (computed.toLowerCase() !== signature.toLowerCase()) {
      throw makeGatewayPublicError("invalid signature", { code: "PAYSTACK_SIGNATURE_INVALID", statusCode: 400 });
    }

    let payload = null;
    try {
      payload = rawBody ? JSON.parse(rawBody) : {};
    } catch (_err) {
      throw makeGatewayPublicError("invalid json", { code: "PAYSTACK_JSON_INVALID", statusCode: 400 });
    }

    const data = payload?.data && typeof payload.data === "object" ? payload.data : {};
    const eventName = normalize(payload?.event).toLowerCase();
    if (["transfer.success", "transfer.failed", "transfer.reversed"].includes(eventName)) {
      return processPaystackTransferEvent({ payload, eventName, source: "WEBHOOK" });
    }
    if (eventName.startsWith("refund.")) {
      return processPaystackRefundEvent({ payload, eventName });
    }
    const reference = normalize(data.reference || data?.metadata?.providerIntentRef);
    if (reference.startsWith(ADDON_CARD_REFERENCE_PREFIX)) {
      // a church paying Churpay for the Purchase add-on by card: never giving, never a payment intent
      return applyPaystackAddonEvent({ eventName, data });
    }
    if (reference.startsWith(MESSAGE_PACK_REFERENCE_PREFIX)) {
      // a church buying extra WhatsApp/SMS messages from Churpay: never giving, never a payment intent
      return applyPaystackMessagePackEvent({ eventName, data });
    }
    const subscriptionCode = extractPaystackSubscriptionCode(data);
    if (!reference) {
      return buildPaystackSubscriptionLifecycleEvent({ payload, data });
    }

    const intent = await db.oneOrNone(
      "select * from payment_intents where m_payment_id=$1 or provider_intent_ref=$1 limit 1",
      [reference]
    );
    let eventData = data;
    if (!intent && subscriptionCode && !normalize(data?.metadata?.churchId || data?.metadata?.church_id)) {
      const row = await resolvePaystackSubscriptionChurch(subscriptionCode);
      if (row?.churchId) {
        eventData = {
          ...data,
          metadata: {
            ...(data?.metadata && typeof data.metadata === "object" ? data.metadata : {}),
            churchId: row.churchId,
            planCode: row.planCode || null,
            source: "CHURPAY_GROWTH_SUBSCRIPTION",
          },
        };
      }
    }
    return buildPaystackPaymentEvent({ payload, data: eventData, intent });
  }

  async refund(input = {}) {
    const transaction = normalize(input.transaction || input.providerIntentRef || input.reference || input.providerRef);
    const amount = Number(input.amount || 0);
    if (!transaction) {
      throw makeGatewayError("transaction is required for Paystack refund", {
        code: "PAYSTACK_REFUND_TRANSACTION_REQUIRED",
        statusCode: 400,
      });
    }
    if (!hasPaystackSecretKey()) {
      throw makeGatewayError("PAYSTACK_SECRET_KEY is not configured", {
        code: "PAYSTACK_SECRET_KEY_MISSING",
        statusCode: 500,
      });
    }

    const body = {
      transaction,
      merchant_note: normalize(input.merchantNote || input.reason || "ChurPay refund"),
      customer_note: normalize(input.customerNote || input.reason || "Refund requested by ChurPay"),
    };
    if (Number.isFinite(amount) && amount > 0) {
      body.amount = toPaystackSubunit(amount);
    }

    const result = await paystackRequest("/refund", { method: "POST", body });
    const data = result?.data || {};
    return {
      ok: result?.status === true,
      provider: this.provider,
      refundId: normalize(data.id || data.refund_id) || null,
      refundReference: normalize(data.reference || data.transaction_reference) || null,
      status: normalize(data.status || result?.message || "requested") || "requested",
      amount: Number.isFinite(Number(data.amount)) ? toCurrencyNumber(Number(data.amount) / 100) : amount || null,
      currency: normalize(data.currency || input.currency || "ZAR").toUpperCase() || "ZAR",
      raw: result,
    };
  }
}
