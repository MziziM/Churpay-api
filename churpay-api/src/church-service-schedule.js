export const DEFAULT_CHURCH_TIMEZONE = "Africa/Johannesburg";
export const MAX_WEEKLY_CHURCH_SERVICES = 12;

const SERVICE_TIME_PATTERN = /^([01]\d|2[0-3]):([0-5]\d)$/;

function normalizeText(value, maxLength) {
  return String(value || "").trim().slice(0, maxLength);
}

export function normalizeChurchServiceSchedule(value, { requireOne = false } = {}) {
  const rows = Array.isArray(value) ? value : [];
  const normalized = [];
  const seen = new Set();

  for (const raw of rows.slice(0, MAX_WEEKLY_CHURCH_SERVICES)) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) continue;
    const dayOfWeek = Number(raw.dayOfWeek);
    const startTime = normalizeText(raw.startTime, 5);
    if (!Number.isInteger(dayOfWeek) || dayOfWeek < 0 || dayOfWeek > 6) continue;
    if (!SERVICE_TIME_PATTERN.test(startTime)) continue;

    const serviceName = normalizeText(raw.serviceName, 120) || "Main service";
    const durationValue = Number(raw.durationMinutes);
    const durationMinutes = Number.isFinite(durationValue)
      ? Math.max(15, Math.min(360, Math.round(durationValue)))
      : 120;
    const timezone = normalizeText(raw.timezone, 80) || DEFAULT_CHURCH_TIMEZONE;
    const key = `${dayOfWeek}|${startTime}|${serviceName.toLowerCase()}`;
    if (seen.has(key)) continue;
    seen.add(key);
    normalized.push({
      serviceName,
      dayOfWeek,
      startTime,
      durationMinutes,
      timezone,
      active: raw.active !== false,
      autoCreate: raw.autoCreate !== false,
    });
  }

  if (requireOne && !normalized.some((row) => row.active && row.autoCreate)) {
    throw new Error("Add at least one weekly service time.");
  }
  return normalized;
}
