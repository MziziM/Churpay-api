import crypto from "node:crypto";
import { db } from "../db.js";
import {
  paystackAllowMainAccountSettlement,
  hasPaystackSecretKey,
  paystackMode,
  paystackFeeBearer,
  resolveChurchPaystackSubaccount,
  toPaystackSubunit,
} from "../paystack-church.js";
import { processPaystackTransferEvent } from "../payouts.js";
import { PaymentGateway, makeGatewayError, normalizeGatewayStatus } from "./payment-gateway.js";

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
  const churchId = normalize(intent?.church_id || metadata.churchId || metadata.church_id);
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
    source: normalize(intent?.source || metadata.source).toUpperCase() || null,
    metadata: {
      rawParams,
      intentSnapshot: intent || null,
      paystackEvent: normalize(payload?.event),
      paystackMetadata: metadata,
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
  if (!mappedEventType || !subscriptionCode) return { kind: "IGNORED_WEBHOOK", provider: "paystack", reason: "unsupported_subscription_event" };

  const row = await resolvePaystackSubscriptionChurch(subscriptionCode);
  const churchId = normalize(metadata.churchId || metadata.church_id || row?.churchId);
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
    planCode: normalize(metadata.planCode || metadata.plan_code || row?.planCode || null),
    providerPaymentId,
    providerSubscriptionId: subscriptionCode,
    eventKey: ["paystack", eventName || "subscription", subscriptionCode, providerPaymentId || normalize(data?.status)].filter(Boolean).join(":"),
    amountCents,
    currency: normalize(data?.currency || "ZAR").toUpperCase() || "ZAR",
    payload,
  };
}

function paystackCheckoutChannels() {
  const configured = String(process.env.PAYSTACK_CHECKOUT_CHANNELS || "")
    .split(",")
    .map((item) => item.trim().toLowerCase())
    .filter(Boolean);
  if (configured.length) return configured;
  return [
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
  ];
}

function normalizePaystackChannels(value) {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => normalize(item).toLowerCase())
    .filter(Boolean);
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
    const churchSubaccount = useMainAccount
      ? null
      : input.subaccountCode
        ? { subaccountCode: normalize(input.subaccountCode) }
        : await resolveChurchPaystackSubaccount(churchId);
    const allowMainAccountSettlement = Boolean(input.allowMainAccountSettlement || paystackAllowMainAccountSettlement());
    if (!churchSubaccount?.subaccountCode && !allowMainAccountSettlement) {
      throw makeGatewayError("Paystack is not connected for this church. Add a church subaccount first.", {
        code: "PAYSTACK_NOT_CONNECTED",
        statusCode: 503,
      });
    }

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
    const churchSubaccount = useMainAccount
      ? null
      : input.subaccountCode
        ? { subaccountCode: normalize(input.subaccountCode) }
        : await resolveChurchPaystackSubaccount(churchId);
    const allowMainAccountSettlement = Boolean(input.allowMainAccountSettlement || paystackAllowMainAccountSettlement());
    if (!churchSubaccount?.subaccountCode && !allowMainAccountSettlement) {
      throw makeGatewayError("Paystack is not connected for this church. Add a church subaccount first.", {
        code: "PAYSTACK_NOT_CONNECTED",
        statusCode: 503,
      });
    }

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
    const reference = normalize(data.reference || data?.metadata?.providerIntentRef);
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
