// How long a notification waits before its next try (src/notification-jobs.js).
// 2026-12-01: Expo answered 503 for under a minute; three tries inside 45 seconds gave one push up for good.

/** The wait before the next try: 1, 3, 9 then 18 times the base (1, 3, 9 and 18 minutes at the default). */
export function outboxRetryDelayMs(baseMs, attemptCount) {
  const steps = [1, 3, 9, 18];
  return baseMs * steps[Math.min(steps.length, Math.max(1, Math.trunc(Number(attemptCount) || 1))) - 1];
}
