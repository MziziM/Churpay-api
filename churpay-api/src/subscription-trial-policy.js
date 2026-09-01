function toDateOrNow(value) {
  const parsed = value instanceof Date ? new Date(value.getTime()) : new Date(String(value || ""));
  return Number.isFinite(parsed.getTime()) ? parsed : new Date();
}

function positiveInteger(value) {
  const parsed = Math.trunc(Number(value || 0));
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
}

function addCalendarMonthsClamped(dateValue, months) {
  const next = toDateOrNow(dateValue);
  const originalDay = next.getUTCDate();
  next.setUTCDate(1);
  next.setUTCMonth(next.getUTCMonth() + Math.min(positiveInteger(months) || 0, 24));
  const lastDayOfTargetMonth = new Date(Date.UTC(next.getUTCFullYear(), next.getUTCMonth() + 1, 0)).getUTCDate();
  next.setUTCDate(Math.min(originalDay, lastDayOfTargetMonth));
  return next;
}

export function resolveChurchTrialEndAt({ startedAt = new Date(), trialDays = 30, trialMonths = null } = {}) {
  const start = toDateOrNow(startedAt);
  const months = positiveInteger(trialMonths);
  if (months) return addCalendarMonthsClamped(start, months);
  const days = positiveInteger(trialDays) || 30;
  return new Date(start.getTime() + days * 24 * 60 * 60 * 1000);
}
