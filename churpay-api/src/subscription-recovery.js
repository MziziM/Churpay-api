export function isSubscriptionRecovery(subscription) {
  return ["PAST_DUE", "GRACE", "SUSPENDED"].includes(subscription?.status)
    && !!subscription?.pastDueAt && subscription?.provider === "paystack" && !!subscription?.providerSubscriptionId;
}

export function subscriptionRecoveryMetadata(subscription, providerSubscription) {
  if (!isSubscriptionRecovery(subscription)) return {};
  const cycle = subscription.currentPeriodEnd || subscription.pastDueAt;
  const next = providerSubscription?.nextPaymentDate;
  if (!next || new Date(next).getTime() <= Date.now() || new Date(next).getTime() <= new Date(cycle).getTime()) {
    throw new Error("The provider billing period needs review before this subscription can be paid. Please contact support.");
  }
  return {
    subscriptionRecovery: true,
    providerSubscriptionId: subscription.providerSubscriptionId,
    recoveryPastDueAt: new Date(subscription.pastDueAt).toISOString(),
    retryCycleAt: new Date(cycle).toISOString(),
    providerNextPaymentDate: next,
  };
}

export async function findOpenSubscriptionRecovery(db, churchId, pastDueAt) {
  return db.oneOrNone(`select id, m_payment_id, status, metadata from payment_intents
    where church_id=$1 and source='CHURPAY_GROWTH_SUBSCRIPTION'
      and metadata->>'subscriptionRecovery'='true'
      and (metadata->>'recoveryPastDueAt')::timestamptz=$2
      and status in ('PENDING','PAID')
    order by created_at desc limit 1`, [churchId, pastDueAt]);
}
