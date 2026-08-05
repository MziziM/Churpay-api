const DEFAULT_CHURCH_LIFE_TIMEZONE = "Africa/Johannesburg";

const formatterCache = new Map();

function formatterFor(timezone) {
  const key = String(timezone || DEFAULT_CHURCH_LIFE_TIMEZONE).trim() || DEFAULT_CHURCH_LIFE_TIMEZONE;
  if (!formatterCache.has(key)) {
    formatterCache.set(
      key,
      new Intl.DateTimeFormat("en-CA", {
        timeZone: key,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hourCycle: "h23",
      })
    );
  }
  return formatterCache.get(key);
}

function datePartsInTimezone(date, timezone) {
  const parts = formatterFor(timezone)
    .formatToParts(date)
    .reduce((result, part) => {
      if (part.type !== "literal") result[part.type] = Number(part.value);
      return result;
    }, {});
  return {
    year: parts.year,
    month: parts.month,
    day: parts.day,
    hour: parts.hour,
    minute: parts.minute,
    second: parts.second,
  };
}

function zonedLocalDateTimeToDate(parts, timezone) {
  const localClockUtc = Date.UTC(
    parts.year,
    parts.month - 1,
    parts.day,
    parts.hour,
    parts.minute,
    parts.second
  );
  let candidateMs = localClockUtc;

  // Resolve the IANA-zone offset at the target instant. Repeating also handles
  // zones whose offset changes near daylight-saving boundaries.
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const rendered = datePartsInTimezone(new Date(candidateMs), timezone);
    const renderedClockUtc = Date.UTC(
      rendered.year,
      rendered.month - 1,
      rendered.day,
      rendered.hour,
      rendered.minute,
      rendered.second
    );
    const nextCandidateMs = localClockUtc - (renderedClockUtc - candidateMs);
    if (nextCandidateMs === candidateMs) break;
    candidateMs = nextCandidateMs;
  }

  const candidate = new Date(candidateMs + parts.millisecond);
  const rendered = datePartsInTimezone(candidate, timezone);
  const matches = ["year", "month", "day", "hour", "minute", "second"].every(
    (key) => rendered[key] === parts[key]
  );
  return matches ? candidate : null;
}

export function resolveChurchLifeTimezone() {
  return (
    String(process.env.CHURCH_LIFE_TIMEZONE || process.env.NOTIFICATION_TIMEZONE || DEFAULT_CHURCH_LIFE_TIMEZONE).trim() ||
    DEFAULT_CHURCH_LIFE_TIMEZONE
  );
}

export function parseChurchLifeDateTime(value, { timezone = resolveChurchLifeTimezone() } = {}) {
  if (value == null || value === "") return null;
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : new Date(value.getTime());
  }

  const text = String(value).trim();
  if (!text) return null;

  // Values that already include Z or a numeric offset describe an absolute
  // instant and must never be reinterpreted.
  if (/(?:z|[+-]\d{2}:?\d{2})$/i.test(text)) {
    const parsed = new Date(text);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }

  const localMatch = text.match(
    /^(\d{4})-(\d{2})-(\d{2})[T\s](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/
  );
  if (!localMatch) {
    const parsed = new Date(text);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }

  try {
    return zonedLocalDateTimeToDate(
      {
        year: Number(localMatch[1]),
        month: Number(localMatch[2]),
        day: Number(localMatch[3]),
        hour: Number(localMatch[4]),
        minute: Number(localMatch[5]),
        second: Number(localMatch[6] || 0),
        millisecond: Number(String(localMatch[7] || "0").padEnd(3, "0")),
      },
      timezone
    );
  } catch (_) {
    return null;
  }
}

export { DEFAULT_CHURCH_LIFE_TIMEZONE };
