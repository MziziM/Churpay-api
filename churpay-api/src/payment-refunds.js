import crypto from "node:crypto";

import db from "./db.js";
import { PaymentGatewayFactory } from "./payments/index.js";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function toCurrencyNumber(value) {
  const numeric = Number(value || 0);
  if (!Number.isFinite(numeric)) return 0;
  return Math.round(numeric * 100) / 100;
}

function cleanText(value, fallback = "") {
  const text = String(value ?? "").trim();
  return text || fallback;
}

function httpError(message, statusCode = 400, code = "refund_error") {
  const error = new Error(message);
  error.statusCode = statusCode;
  error.code = code;
  return error;
}

function normalizeActor(actor = {}) {
  return {
    email: cleanText(actor.email, "system"),
    role: cleanText(actor.role, "system").toUpperCase(),
    source: cleanText(actor.source, "system"),
  };
}

function normalizeMetadata(value) {
  if (value && typeof value === "object" && !Array.isArray(value)) return value;
  return {};
}

function existingRefundRecord(metadata) {
  const source = normalizeMetadata(metadata);
  if (source.refund && typeof source.refund === "object") {
    return { key: "refund", value: source.refund };
  }
  if (source.eventTicketRefund && typeof source.eventTicketRefund === "object") {
    return { key: "eventTicketRefund", value: source.eventTicketRefund };
  }
  return null;
}

function makePayloadHash(payload) {
  return crypto.createHash("sha256").update(JSON.stringify(payload)).digest("hex");
}

async function loadRefundTarget({ transactionId, paymentIntentId, churchId = null }) {
  const scopedChurchId = churchId || null;
  const txId = cleanText(transactionId);
  if (txId && !UUID_RE.test(txId)) {
    throw httpError("Invalid transaction id.", 400, "invalid_transaction_id");
  }
  if (paymentIntentId && !UUID_RE.test(paymentIntentId)) {
    throw httpError("Invalid payment intent id.", 400, "invalid_payment_intent_id");
  }

  if (txId) {
    const row = await db.oneOrNone(
      `
        select
          t.id as "transactionId",
          t.church_id as "churchId",
          t.reference,
          t.amount::numeric as "transactionAmount",
          coalesce(t.amount_gross, t.amount)::numeric as "transactionAmountGross",
          t.provider as "transactionProvider",
          t.provider_payment_id as "transactionProviderPaymentId",
          pi.id as "paymentIntentId",
          pi.church_id as "paymentIntentChurchId",
          pi.amount::numeric as "intentAmount",
          coalesce(pi.amount_gross, pi.amount)::numeric as "intentAmountGross",
          coalesce(pi.currency, t.currency, 'ZAR') as currency,
          pi.provider as "intentProvider",
          pi.m_payment_id as "mPaymentId",
          pi.provider_intent_ref as "providerIntentRef",
          pi.status as "intentStatus",
          coalesce(pi.metadata, '{}'::jsonb) as metadata
        from transactions t
        left join payment_intents pi on pi.id = t.payment_intent_id
        where t.id = $1::uuid
          and ($2::uuid is null or t.church_id = $2::uuid)
        limit 1
      `,
      [txId, scopedChurchId]
    );
    if (row) return row;
  }

  const intentId = cleanText(paymentIntentId || txId);
  if (!intentId || !UUID_RE.test(intentId)) {
    throw httpError("Transaction not found.", 404, "transaction_not_found");
  }

  const row = await db.oneOrNone(
    `
      select
        t.id as "transactionId",
        coalesce(t.church_id, pi.church_id) as "churchId",
        t.reference,
        t.amount::numeric as "transactionAmount",
        coalesce(t.amount_gross, t.amount)::numeric as "transactionAmountGross",
        t.provider as "transactionProvider",
        t.provider_payment_id as "transactionProviderPaymentId",
        pi.id as "paymentIntentId",
        pi.church_id as "paymentIntentChurchId",
        pi.amount::numeric as "intentAmount",
        coalesce(pi.amount_gross, pi.amount)::numeric as "intentAmountGross",
        coalesce(pi.currency, t.currency, 'ZAR') as currency,
        pi.provider as "intentProvider",
        pi.m_payment_id as "mPaymentId",
        pi.provider_intent_ref as "providerIntentRef",
        pi.status as "intentStatus",
        coalesce(pi.metadata, '{}'::jsonb) as metadata
      from payment_intents pi
      left join transactions t on t.payment_intent_id = pi.id
      where pi.id = $1::uuid
        and ($2::uuid is null or pi.church_id = $2::uuid)
      order by t.created_at desc nulls last
      limit 1
    `,
    [intentId, scopedChurchId]
  );
  if (!row) throw httpError("Transaction not found.", 404, "transaction_not_found");
  return row;
}

function resolveRefundAmount(target, requestedAmount) {
  const original = toCurrencyNumber(
    target.intentAmountGross ||
      target.intentAmount ||
      target.transactionAmountGross ||
      target.transactionAmount ||
      0
  );
  if (original <= 0) {
    throw httpError("This transaction has no refundable amount.", 400, "refund_amount_missing");
  }

  const amount =
    requestedAmount === undefined || requestedAmount === null || requestedAmount === ""
      ? original
      : toCurrencyNumber(requestedAmount);
  if (amount <= 0) {
    throw httpError("Refund amount must be greater than zero.", 400, "invalid_refund_amount");
  }
  if (amount > original) {
    throw httpError("Refund amount cannot be greater than the original transaction.", 400, "refund_amount_exceeds_transaction");
  }
  return amount;
}

async function writeRefundMetadata(paymentIntentId, refundRecord) {
  if (!paymentIntentId) {
    throw httpError("This transaction is not linked to a payment intent.", 400, "payment_intent_missing");
  }
  await db.none(
    `
      update payment_intents
      set metadata = coalesce(metadata, '{}'::jsonb) || jsonb_build_object('refund', $2::jsonb),
          updated_at = now()
      where id = $1::uuid
    `,
    [paymentIntentId, JSON.stringify(refundRecord)]
  );
}

async function writeRefundPaymentEvent({ target, refundRecord, actor, type }) {
  const payload = {
    refund: refundRecord,
    actor,
    transactionId: target.transactionId || null,
    paymentIntentId: target.paymentIntentId || null,
  };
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
          payload_hash
        )
        values (
          $1::uuid,
          $2,
          $3,
          $4,
          $5,
          $6,
          $7::uuid,
          'refund',
          $8::jsonb,
          $9::jsonb,
          $10
        )
      `,
      [
        target.paymentIntentId || null,
        refundRecord.provider || target.intentProvider || target.transactionProvider || "manual",
        type,
        refundRecord.status || "requested",
        refundRecord.amount || null,
        refundRecord.currency || target.currency || "ZAR",
        target.churchId || target.paymentIntentChurchId || null,
        JSON.stringify(payload),
        JSON.stringify({ actor, refund: refundRecord }),
        makePayloadHash(payload),
      ]
    );
  } catch (error) {
    console.warn("[refund] payment event audit failed", error?.message || error);
  }
}

function buildBaseRefundRecord({ target, actor, amount, reason, status, ok }) {
  return {
    requestedAt: new Date().toISOString(),
    requestedBy: actor.email,
    actorRole: actor.role,
    actorSource: actor.source,
    transactionId: target.transactionId || null,
    paymentIntentId: target.paymentIntentId || null,
    churchId: target.churchId || target.paymentIntentChurchId || null,
    amount,
    currency: target.currency || "ZAR",
    reason,
    provider: target.intentProvider || target.transactionProvider || "manual",
    ok,
    status,
  };
}

function buildResult({ target, refundRecord, skipped = false, existingKey = null, manualFollowUp = false }) {
  return {
    ok: Boolean(refundRecord.ok),
    skipped,
    existingKey,
    manualFollowUp,
    transactionId: target.transactionId || null,
    paymentIntentId: target.paymentIntentId || null,
    churchId: target.churchId || target.paymentIntentChurchId || null,
    amount: refundRecord.amount,
    currency: refundRecord.currency || target.currency || "ZAR",
    status: refundRecord.status,
    refundId: refundRecord.refundId || null,
    refundReference: refundRecord.refundReference || null,
    provider: refundRecord.provider || target.intentProvider || target.transactionProvider || null,
    reason: refundRecord.reason || null,
    requestedAt: refundRecord.requestedAt || null,
    requestedBy: refundRecord.requestedBy || null,
    error: refundRecord.error || null,
    code: refundRecord.code || null,
    refund: refundRecord,
  };
}

export async function recordTransactionRefundRequest({ transactionId, paymentIntentId, churchId = null, amount, reason, actor }) {
  const target = await loadRefundTarget({ transactionId, paymentIntentId, churchId });
  const existing = existingRefundRecord(target.metadata);
  if (existing) {
    return buildResult({
      target,
      refundRecord: existing.value,
      skipped: true,
      existingKey: existing.key,
    });
  }

  const normalizedActor = normalizeActor(actor);
  const refundAmount = resolveRefundAmount(target, amount);
  const refundReason = cleanText(reason);
  if (!refundReason) {
    throw httpError("Refund reason is required.", 400, "refund_reason_required");
  }
  if (!target.paymentIntentId) {
    throw httpError("This transaction is not linked to a refundable payment intent.", 400, "payment_intent_missing");
  }

  const refundRecord = {
    ...buildBaseRefundRecord({
      target,
      actor: normalizedActor,
      amount: refundAmount,
      reason: refundReason,
      status: "requested",
      ok: false,
    }),
    code: "REFUND_OWNER_REVIEW_REQUIRED",
  };
  await writeRefundMetadata(target.paymentIntentId, refundRecord);
  await writeRefundPaymentEvent({
    target,
    refundRecord,
    actor: normalizedActor,
    type: "refund.requested",
  });
  return buildResult({ target, refundRecord });
}

export async function requestTransactionRefund({ transactionId, paymentIntentId, churchId = null, amount, reason, actor }) {
  const target = await loadRefundTarget({ transactionId, paymentIntentId, churchId });
  const existing = existingRefundRecord(target.metadata);
  if (existing) {
    return buildResult({
      target,
      refundRecord: existing.value,
      skipped: true,
      existingKey: existing.key,
    });
  }

  const normalizedActor = normalizeActor(actor);
  const refundAmount = resolveRefundAmount(target, amount);
  const refundReason = cleanText(reason);
  if (!refundReason) {
    throw httpError("Refund reason is required.", 400, "refund_reason_required");
  }
  if (!target.paymentIntentId) {
    throw httpError("This transaction is not linked to a refundable payment intent.", 400, "payment_intent_missing");
  }

  const providerReference =
    cleanText(target.mPaymentId) ||
    cleanText(target.providerIntentRef) ||
    cleanText(target.transactionProviderPaymentId) ||
    cleanText(target.reference);
  if (!providerReference) {
    throw httpError("This transaction has no provider reference to refund.", 400, "refund_reference_missing");
  }

  const base = buildBaseRefundRecord({
    target,
    actor: normalizedActor,
    amount: refundAmount,
    reason: refundReason,
    status: "pending",
    ok: false,
  });

  let refundRecord;
  let manualFollowUp = false;
  try {
    const gateway = await PaymentGatewayFactory.get(target.churchId || target.paymentIntentChurchId);
    const refund = await gateway.refund({
      transaction: providerReference,
      amount: refundAmount,
      currency: target.currency || "ZAR",
      reason: refundReason,
      merchantNote: refundReason,
      customerNote: refundReason,
    });
    refundRecord = {
      ...base,
      ok: Boolean(refund.ok),
      status: refund.status || (refund.ok ? "processed" : "pending"),
      refundId: refund.refundId || null,
      refundReference: refund.refundReference || null,
      provider: refund.provider || base.provider,
    };
  } catch (error) {
    manualFollowUp = true;
    refundRecord = {
      ...base,
      ok: false,
      status: "needs_admin_follow_up",
      error: error?.message || "Refund could not be submitted to the payment provider.",
      code: error?.code || "provider_refund_failed",
    };
  }

  await writeRefundMetadata(target.paymentIntentId, refundRecord);
  await writeRefundPaymentEvent({
    target,
    refundRecord,
    actor: normalizedActor,
    type: manualFollowUp ? "refund.follow_up_required" : "refund.submitted",
  });
  return buildResult({ target, refundRecord, manualFollowUp });
}
