import { findOpenSubscriptionRecovery } from "./subscription-recovery.js";
import { db } from "./db.js";
import { churchSubscriptionPlanConfig } from "./church-subscriptions.js";
import { PaymentGatewayFactory } from "./payments/index.js";
import { applyPaymentEvent } from "./payments/apply-payment-event.js";
import {
  GROWTH_SUBSCRIPTION_MAX_RETRIES,
  makeGrowthSubscriptionRetryReference,
  nextGrowthSubscriptionRetryAt,
} from "./growth-subscription-retry-policy.js";

const SOURCE = "CHURPAY_GROWTH_SUBSCRIPTION";

function normalize(value) {
  return String(value || "").trim();
}

function money(value) {
  const amount = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(amount) ? Number(amount.toFixed(2)) : 0;
}

async function listDueRetries(limit) {
  return db.manyOrNone(
    `
    select
      cs.id,
      cs.church_id as "churchId",
      cs.plan_code as "planCode",
      cs.provider_subscription_id as "providerSubscriptionId",
      cs.price_cents as "priceCents",
      cs.currency,
      cs.past_due_at as "pastDueAt",
      cs.renewal_retry_cycle_at as "retryCycleAt",
      cs.renewal_retry_count as "retryCount",
      cs.renewal_next_retry_at as "nextRetryAt"
    from church_subscriptions cs
    where cs.status in ('PAST_DUE', 'GRACE')
      and cs.provider = 'paystack'
      and coalesce(cs.provider_subscription_id, '') <> ''
      and cs.renewal_next_retry_at <= now()
      and cs.renewal_retry_count < $2
    order by cs.renewal_next_retry_at, cs.updated_at
    limit $1
    `,
    [Math.min(Math.max(Math.trunc(Number(limit) || 25), 1), 100), GROWTH_SUBSCRIPTION_MAX_RETRIES]
  );
}

async function claimRetry(row) {
  return db.oneOrNone(
    `
    update church_subscriptions
    set renewal_last_retry_at = now(),
        renewal_next_retry_at = now() + interval '30 minutes',
        updated_at = now()
    where id = $1
      and status in ('PAST_DUE', 'GRACE')
      and renewal_retry_count = $2
      and renewal_next_retry_at <= now()
    returning id
    `,
    [row.id, Number(row.retryCount || 0)]
  );
}

async function markRetryFailed(row, attemptNumber, message) {
  const cycleAt = row.retryCycleAt || row.nextRetryAt || new Date().toISOString();
  const nextAt =
    attemptNumber < GROWTH_SUBSCRIPTION_MAX_RETRIES
      ? nextGrowthSubscriptionRetryAt(cycleAt, attemptNumber)
      : null;
  await db.none(
    `
    update church_subscriptions
    set renewal_retry_count = $2,
        renewal_next_retry_at = $3,
        renewal_last_retry_error = $4,
        updated_at = now()
    where id = $1 and status in ('PAST_DUE', 'GRACE')
    `,
    [row.id, attemptNumber, nextAt?.toISOString() || null, normalize(message).slice(0, 1000) || "Paystack retry failed"]
  );
}

async function deferRetry(row, message) {
  await db.none(
    `
    update church_subscriptions
    set renewal_next_retry_at = now() + interval '1 hour',
        renewal_last_retry_error = $2,
        updated_at = now()
    where id = $1 and status in ('PAST_DUE', 'GRACE')
    `,
    [row.id, normalize(message).slice(0, 1000) || "Retry temporarily unavailable"]
  );
}

async function loadOrCreateRetryIntent(row, attemptNumber, reference, amount, providerNextPaymentDate) {
  const existing = await db.oneOrNone(
    "select * from payment_intents where m_payment_id=$1 or provider_intent_ref=$1 order by created_at desc limit 1",
    [reference]
  );
  if (existing) return existing;
  return db.one(
    `
    insert into payment_intents (
      church_id, amount, amount_gross, currency, status, provider, channel,
      m_payment_id, provider_intent_ref, item_name, payer_type,
      platform_fee_amount, platform_fee_pct, platform_fee_fixed,
      superadmin_cut_amount, superadmin_cut_pct,
      source, notes, service_date, metadata, created_at, updated_at
    ) values (
      $1,$2,$2,$3,'PENDING','paystack','subscription_retry',
      $4,$4,$5,'admin',
      0,0,0,0,0,
      $6,$7,current_date,$8::jsonb,now(),now()
    )
    returning *
    `,
    [
      row.churchId,
      amount,
      normalize(row.currency || "ZAR").toUpperCase() || "ZAR",
      reference,
      `ChurPay Growth Subscription (${row.planCode}) retry ${attemptNumber}`,
      SOURCE,
      `Automatic Growth renewal retry ${attemptNumber} of ${GROWTH_SUBSCRIPTION_MAX_RETRIES}`,
      JSON.stringify({
        type: SOURCE,
        source: SOURCE,
        churchId: row.churchId,
        planCode: row.planCode,
        providerSubscriptionId: row.providerSubscriptionId,
        retryAttempt: attemptNumber,
        retryCycleAt: row.retryCycleAt,
        providerNextPaymentDate: providerNextPaymentDate || null,
      }),
    ]
  );
}

function eventStatus(event) {
  return normalize(event?.status).toLowerCase();
}

async function applySuccessfulRetry(event) {
  await applyPaymentEvent(event);
}

export async function runGrowthSubscriptionRetryJobs({ limit = 25 } = {}) {
  const enabled = ["1", "true", "yes", "on"].includes(
    String(process.env.GROWTH_SUBSCRIPTION_RETRY_JOBS_ENABLED ?? "true").toLowerCase()
  );
  if (!enabled) return { skipped: true, reason: "disabled" };

  const rows = await listDueRetries(limit);
  const gateway = PaymentGatewayFactory.getByProvider("paystack", { strict: true });
  let processed = 0;
  let charged = 0;
  let failed = 0;
  let deferred = 0;

  for (const row of rows) {
    await db.tx(async (t) => {
      const lock = await t.one("select pg_try_advisory_xact_lock(hashtext($1)) as locked", [`subscription-collection:${row.churchId}`]);
      if (!lock.locked) return;
      if (!(await claimRetry(row))) return;
      const recovery = await findOpenSubscriptionRecovery(db, row.churchId, row.pastDueAt);
      if (recovery) {
        try {
          const event = await gateway.verifyIntent({ intentId: recovery.id, providerIntentRef: recovery.m_payment_id });
          if (eventStatus(event) === "paid") {
            await applySuccessfulRetry(event);
            charged++;
            return;
          }
          if (["failed", "cancelled"].includes(eventStatus(event))) {
            await db.none("update payment_intents set status='FAILED', updated_at=now() where id=$1 and status <> 'PAID'", [recovery.id]);
          } else {
            await deferRetry(row, "Finish the subscription checkout already opened in the admin portal. Automatic retry is paused while that payment is unresolved.");
            deferred++;
            return;
          }
        } catch (err) {
          await deferRetry(row, "Subscription checkout is awaiting verification; no additional debit attempted.");
          deferred++;
          return;
        }
      }
      processed += 1;
      const attemptNumber = Number(row.retryCount || 0) + 1;
      const reference = makeGrowthSubscriptionRetryReference(row.id, row.retryCycleAt, attemptNumber);
      const plan = churchSubscriptionPlanConfig(row.planCode);
      const amount = money(Number(row.priceCents || plan.priceCents || 0) / 100);
      let intent = null;

      try {
        const subscription = await gateway.fetchSubscription({ subscriptionCode: row.providerSubscriptionId });
        intent = await loadOrCreateRetryIntent(
          row,
          attemptNumber,
          reference,
          amount,
          subscription.nextPaymentDate
        );
        let event = null;
        try {
          event = await gateway.verifyIntent({ intentId: intent.id, providerIntentRef: reference });
        } catch (_err) {
          event = null;
        }

        if (eventStatus(event) === "paid") {
          await applySuccessfulRetry(event);
          charged += 1;
          return;
        }
        if (eventStatus(event) === "failed" || eventStatus(event) === "cancelled") {
          await db.none("update payment_intents set status='FAILED', updated_at=now() where id=$1 and status <> 'PAID'", [intent.id]);
          await markRetryFailed(row, attemptNumber, event?.payload?.gateway_response || event?.status);
          failed += 1;
          return;
        }

        const result = await gateway.chargeAuthorization({
          churchId: row.churchId,
          intent,
          amount,
          currency: row.currency || "ZAR",
          source: SOURCE,
          authorizationCode: subscription.authorizationCode,
          payerEmail: subscription.customerEmail,
          providerIntentRef: reference,
          useMainAccount: true,
          allowMainAccountSettlement: true,
          metadata: {
            type: SOURCE,
            churchId: row.churchId,
            planCode: row.planCode,
            providerSubscriptionId: row.providerSubscriptionId,
            retryAttempt: attemptNumber,
            retryCycleAt: row.retryCycleAt,
            providerNextPaymentDate: subscription.nextPaymentDate,
          },
        });
        event = result.event;

        if (eventStatus(event) === "paid") {
          await applySuccessfulRetry(event);
          charged += 1;
        } else if (eventStatus(event) === "failed" || eventStatus(event) === "cancelled") {
          await db.none("update payment_intents set status='FAILED', updated_at=now() where id=$1 and status <> 'PAID'", [intent.id]);
          await markRetryFailed(row, attemptNumber, event?.payload?.gateway_response || event?.status);
          failed += 1;
        } else {
          await deferRetry(row, "Paystack retry is awaiting final verification");
          deferred += 1;
        }
      } catch (err) {
        try {
          if (intent?.id) {
            const verified = await gateway.verifyIntent({ intentId: intent.id, providerIntentRef: reference });
            if (eventStatus(verified) === "paid") {
              await applySuccessfulRetry(verified);
              charged += 1;
              return;
            }
            if (eventStatus(verified) === "failed" || eventStatus(verified) === "cancelled") {
              await db.none("update payment_intents set status='FAILED', updated_at=now() where id=$1 and status <> 'PAID'", [intent.id]);
              await markRetryFailed(row, attemptNumber, verified?.payload?.gateway_response || verified?.status);
              failed += 1;
              return;
            }
          }
        } catch (_verifyErr) {
          // The deterministic reference prevents another debit while verification is retried.
        }
        await deferRetry(row, err?.message || err);
        deferred += 1;
      }
    });
  }

  return { processed, charged, failed, deferred };
}
