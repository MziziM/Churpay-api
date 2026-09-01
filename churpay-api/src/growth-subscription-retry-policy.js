export const GROWTH_SUBSCRIPTION_RETRY_DELAY_DAYS = 3;
export const GROWTH_SUBSCRIPTION_MAX_RETRIES = 2;

export function growthSubscriptionRetryAt(cycleAt, attemptNumber) {
  const base = cycleAt instanceof Date ? cycleAt : new Date(cycleAt);
  const attempt = Math.trunc(Number(attemptNumber));
  if (!Number.isFinite(base.getTime()) || attempt < 1 || attempt > GROWTH_SUBSCRIPTION_MAX_RETRIES) return null;
  return new Date(base.getTime() + attempt * GROWTH_SUBSCRIPTION_RETRY_DELAY_DAYS * 24 * 60 * 60 * 1000);
}

export function nextGrowthSubscriptionRetryAt(cycleAt, completedAttempts) {
  return growthSubscriptionRetryAt(cycleAt, Math.trunc(Number(completedAttempts || 0)) + 1);
}

export function makeGrowthSubscriptionRetryReference(subscriptionId, cycleAt, attemptNumber) {
  const id = String(subscriptionId || "").replace(/[^a-z0-9]/gi, "").slice(0, 16).toUpperCase();
  const cycle = new Date(cycleAt);
  const stamp = Number.isFinite(cycle.getTime()) ? cycle.toISOString().replace(/[^0-9]/g, "").slice(0, 14) : "UNKNOWN";
  const attempt = Math.max(1, Math.trunc(Number(attemptNumber) || 1));
  return `CGR-${id}-${stamp}-R${attempt}`;
}
