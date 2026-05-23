import crypto from "node:crypto";
import { db } from "./db.js";
import { PaymentGatewayFactory } from "./payments/index.js";

const STALE_PENDING_ISSUE_CODE = "STALE_PENDING_INTENT";
const WORKER_NAME = "payment-intent-reconcile-jobs";

function normalize(value) {
  return String(value || "").trim();
}

function normalizeProvider(value) {
  return normalize(value || "paystack").toLowerCase() || "paystack";
}

function normalizeIntentStatus(value) {
  return normalize(value).toUpperCase();
}

function toPositiveInt(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

function toCurrencyNumberOrNull(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  return Number(n.toFixed(2));
}

function hashPayload(value) {
  return crypto.createHash("sha256").update(JSON.stringify(value || {})).digest("hex");
}

function ageMinutesFrom(intent) {
  const base = Date.parse(String(intent?.updatedAt || intent?.createdAt || ""));
  if (!Number.isFinite(base)) return 0;
  return Math.max(0, Math.floor((Date.now() - base) / 60000));
}

function mapGatewayStatusToIntentStatus(gatewayStatus) {
  const status = normalize(gatewayStatus).toLowerCase();
  if (status === "paid") return "PAID";
  if (status === "failed") return "FAILED";
  if (status === "cancelled" || status === "canceled") return "CANCELLED";
  if (status === "refunded") return "REFUNDED";
  return "PENDING";
}

function shouldUseGatewayStatus(gatewayStatus) {
  const mapped = mapGatewayStatusToIntentStatus(gatewayStatus);
  return mapped !== "PENDING";
}

function buildIntentEvidence(intent) {
  return {
    transactionId: intent?.transactionId || null,
    paidEventId: intent?.paidEventId || null,
    paidProviderEventId: intent?.paidProviderEventId || null,
    transactionProviderPaymentId: intent?.transactionProviderPaymentId || null,
    providerPaymentId: intent?.providerPaymentId || null,
  };
}

async function listStalePendingIntents({ provider, staleMinutes, limit }) {
  return db.manyOrNone(
    `
    select
      pi.id,
      pi.church_id as "churchId",
      pi.provider,
      pi.provider_intent_ref as "providerIntentRef",
      pi.provider_payment_id as "providerPaymentId",
      pi.m_payment_id as "mPaymentId",
      pi.status,
      coalesce(nullif(to_jsonb(pi)->>'source', ''), 'DIRECT_APP') as source,
      pi.amount,
      pi.currency,
      pi.created_at as "createdAt",
      pi.updated_at as "updatedAt",
      tx.id as "transactionId",
      tx.provider_payment_id as "transactionProviderPaymentId",
      tx.created_at as "transactionCreatedAt",
      paid_evt.id as "paidEventId",
      paid_evt.provider_event_id as "paidProviderEventId",
      paid_evt.created_at as "paidEventCreatedAt"
    from payment_intents pi
    left join lateral (
      select
        t.id,
        t.provider_payment_id,
        t.created_at
      from transactions t
      where t.payment_intent_id = pi.id
      order by t.created_at desc
      limit 1
    ) tx on true
    left join lateral (
      select
        pe.id,
        pe.provider_event_id,
        pe.created_at
      from payment_events pe
      where pe.intent_id = pi.id
        and upper(coalesce(pe.status, '')) = 'PAID'
      order by pe.created_at desc
      limit 1
    ) paid_evt on true
    where lower(coalesce(pi.provider, 'paystack')) = $1
      and upper(coalesce(pi.status, 'PENDING')) = 'PENDING'
      and coalesce(pi.updated_at, pi.created_at) <= now() - ($2::int * interval '1 minute')
    order by coalesce(pi.updated_at, pi.created_at) asc
    limit $3
    `,
    [provider, staleMinutes, limit]
  );
}

async function reconcileIntentStatus(intent, { nextStatus, providerRef, reason, evidence, gatewayStatus }) {
  const normalizedStatus = normalizeIntentStatus(nextStatus);
  const provider = normalizeProvider(intent?.provider);
  const resolvedMeta = {
    resolver: WORKER_NAME,
    reason,
    resolvedTo: normalizedStatus,
    resolvedAt: new Date().toISOString(),
    providerRef: providerRef || null,
    gatewayStatus: gatewayStatus || null,
    evidence: evidence || {},
  };

  return db.tx(async (t) => {
    const updated = await t.oneOrNone(
      `
      update payment_intents
      set
        status = $2,
        provider_payment_id = coalesce(provider_payment_id, nullif($3,'')),
        updated_at = now()
      where id = $1
        and upper(coalesce(status, '')) = 'PENDING'
      returning id
      `,
      [intent.id, normalizedStatus, providerRef || null]
    );

    let paymentEventId = null;
    if (updated?.id) {
      const payload = {
        reason,
        reconciler: WORKER_NAME,
        intentId: intent.id,
        nextStatus: normalizedStatus,
        providerRef: providerRef || null,
        gatewayStatus: gatewayStatus || null,
        evidence: evidence || {},
      };
      const eventRow = await t.oneOrNone(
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
          $1,$2,$3,'PAYMENT_RECONCILED',$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11,now()
        )
        on conflict do nothing
        returning id
        `,
        [
          intent.id,
          provider,
          `RECONCILE:${intent.id}:${normalizedStatus}`,
          normalizedStatus,
          toCurrencyNumberOrNull(intent?.amount),
          normalize(intent?.currency || "ZAR").toUpperCase() || "ZAR",
          intent?.churchId || null,
          normalize(intent?.source).toUpperCase() || null,
          JSON.stringify(payload),
          JSON.stringify(resolvedMeta),
          hashPayload(payload),
        ]
      );
      paymentEventId = eventRow?.id || null;
    }

    const resolvedUpdate = await t.query(
      `
      update payment_reconciliation_incidents
      set
        status = 'RESOLVED',
        details = coalesce(details, '{}'::jsonb) || $2::jsonb,
        resolved_at = coalesce(resolved_at, now()),
        last_seen_at = now(),
        updated_at = now()
      where intent_id = $1
        and issue_code = $3
        and status = 'OPEN'
      `,
      [intent.id, JSON.stringify(resolvedMeta), STALE_PENDING_ISSUE_CODE]
    );
    const resolvedIncidents = Number(resolvedUpdate?.rowCount || 0);

    return {
      transitioned: Boolean(updated?.id),
      paymentEventId,
      resolvedIncidents,
    };
  });
}

async function upsertStalePendingIncident(intent, { provider, ageMinutes, severity, gatewayStatus, gatewayError }) {
  const details = {
    intentId: intent.id,
    status: normalizeIntentStatus(intent?.status || "PENDING"),
    source: normalize(intent?.source).toUpperCase() || null,
    churchId: intent?.churchId || null,
    providerIntentRef: intent?.providerIntentRef || intent?.mPaymentId || null,
    providerPaymentId: intent?.providerPaymentId || null,
    ageMinutes,
    gatewayStatus: gatewayStatus || null,
    gatewayError: gatewayError || null,
    evidence: buildIntentEvidence(intent),
    worker: WORKER_NAME,
    seenAt: new Date().toISOString(),
  };

  await db.none(
    `
    insert into payment_reconciliation_incidents (
      intent_id,
      provider,
      issue_code,
      status,
      severity,
      details,
      first_seen_at,
      last_seen_at,
      created_at,
      updated_at
    )
    values (
      $1,$2,$3,'OPEN',$4,$5::jsonb,now(),now(),now(),now()
    )
    on conflict (intent_id, issue_code, status)
    do update set
      provider = excluded.provider,
      severity = excluded.severity,
      details = excluded.details,
      last_seen_at = now(),
      updated_at = now()
    `,
    [intent.id, provider, STALE_PENDING_ISSUE_CODE, severity, JSON.stringify(details)]
  );
}

export async function runPaymentIntentReconciliationJobs(options = {}) {
  const provider = normalizeProvider(options.provider || process.env.PAYMENT_INTENT_RECONCILE_PROVIDER || "paystack");
  const staleMinutes = toPositiveInt(
    options.staleMinutes ?? process.env.PAYMENT_INTENT_RECONCILE_STALE_MINUTES,
    30,
    { min: 5, max: 60 * 24 * 7 }
  );
  const limit = toPositiveInt(
    options.limit ?? process.env.PAYMENT_INTENT_RECONCILE_BATCH_SIZE,
    25,
    { min: 1, max: 500 }
  );
  const criticalAfterMinutes = toPositiveInt(
    options.criticalAfterMinutes ?? process.env.PAYMENT_INTENT_RECONCILE_CRITICAL_AFTER_MINUTES,
    180,
    { min: 10, max: 60 * 24 * 30 }
  );
  const useGatewayStatus =
    typeof options.useGatewayStatus === "boolean"
      ? options.useGatewayStatus
      : !["0", "false", "no", "off"].includes(
          normalize(process.env.PAYMENT_INTENT_RECONCILE_USE_GATEWAY_STATUS ?? "1").toLowerCase()
        );

  const rows = await listStalePendingIntents({ provider, staleMinutes, limit });
  const result = {
    ok: true,
    provider,
    scanned: rows.length,
    reconciled: 0,
    reconciledPaid: 0,
    reconciledTerminal: 0,
    flagged: 0,
    resolvedIncidents: 0,
    gatewayErrors: 0,
  };

  if (!rows.length) return result;

  const gateway = useGatewayStatus ? PaymentGatewayFactory.getByProvider(provider) : null;

  for (const row of rows) {
    const evidence = buildIntentEvidence(row);
    let gatewayStatus = null;
    let gatewayProviderRef = null;
    let gatewayError = null;

    if (gateway) {
      try {
        const statusResult = await gateway.getIntentStatus({ intentId: row.id });
        gatewayStatus = normalize(statusResult?.status || "");
        gatewayProviderRef = normalize(statusResult?.providerRef || "");
      } catch (err) {
        result.gatewayErrors += 1;
        gatewayError = normalize(err?.message || err) || "gateway status check failed";
      }
    }

    let nextStatus = null;
    let reason = "";
    let providerRef = normalize(row?.providerPaymentId) || normalize(row?.transactionProviderPaymentId) || normalize(row?.paidProviderEventId);

    if (shouldUseGatewayStatus(gatewayStatus)) {
      nextStatus = mapGatewayStatusToIntentStatus(gatewayStatus);
      reason = "gateway_status";
      if (gatewayProviderRef) providerRef = gatewayProviderRef;
    } else if (row?.transactionId || row?.paidEventId) {
      nextStatus = "PAID";
      reason = "local_paid_evidence";
    }

    if (nextStatus && nextStatus !== "PENDING") {
      const reconciled = await reconcileIntentStatus(row, {
        nextStatus,
        providerRef: providerRef || null,
        reason,
        evidence,
        gatewayStatus: gatewayStatus || null,
      });
      if (reconciled.transitioned) {
        result.reconciled += 1;
        if (nextStatus === "PAID") result.reconciledPaid += 1;
        else result.reconciledTerminal += 1;
      }
      result.resolvedIncidents += Number(reconciled?.resolvedIncidents || 0);
      continue;
    }

    const ageMinutes = ageMinutesFrom(row);
    const severity = ageMinutes >= criticalAfterMinutes ? "CRITICAL" : "WARN";
    await upsertStalePendingIncident(row, {
      provider,
      ageMinutes,
      severity,
      gatewayStatus: gatewayStatus || null,
      gatewayError,
    });
    result.flagged += 1;
  }

  return result;
}

export default runPaymentIntentReconciliationJobs;
