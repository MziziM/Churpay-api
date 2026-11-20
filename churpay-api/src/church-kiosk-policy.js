const CASH_COUNTER_ROLES = new Set([
  "member",
  "admin",
  "super",
  "finance",
  "accountant",
  "pastor",
  "volunteer",
  "usher",
  "teacher",
  "kids_team",
  "connect_group_leader",
  "comms",
  "prayer_team_lead",
]);
const POSTGRES_UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isEligibleCashCounterRole(role) {
  return CASH_COUNTER_ROLES.has(String(role || "").trim().toLowerCase());
}

export function normalizeCounterPin(value) {
  const pin = String(value || "").trim();
  return /^\d{4}$/.test(pin) ? pin : "";
}

export function normalizeCashCountEntries(entries, { maxEntries = 50 } = {}) {
  if (!Array.isArray(entries) || entries.length === 0 || entries.length > maxEntries) {
    throw new Error(`entries must contain between 1 and ${maxEntries} fund amounts.`);
  }

  const seen = new Set();
  return entries.map((entry) => {
    const fundId = String(entry?.fundId || "").trim();
    const amountCents = Number(entry?.amountCents);
    if (!POSTGRES_UUID_PATTERN.test(fundId)) {
      throw new Error("Each cash-count entry requires a valid fundId.");
    }
    if (!Number.isSafeInteger(amountCents) || amountCents <= 0 || amountCents > 100_000_000) {
      throw new Error("Each cash-count amountCents must be a positive integer no greater than R1,000,000.");
    }
    if (seen.has(fundId)) throw new Error("Each fund can appear only once in a cash count.");
    seen.add(fundId);
    return { fundId, amountCents };
  });
}

export function validateCashCountPeople({ recorderMemberId, witnessMemberId, recorderPin, witnessPin } = {}) {
  const recorderId = String(recorderMemberId || "").trim();
  const witnessId = String(witnessMemberId || "").trim();
  if (!POSTGRES_UUID_PATTERN.test(recorderId) || !POSTGRES_UUID_PATTERN.test(witnessId)) {
    throw new Error("Recorder and witness must be valid members.");
  }
  if (recorderId === witnessId) throw new Error("Recorder and witness must be different people.");
  const normalizedRecorderPin = normalizeCounterPin(recorderPin);
  const normalizedWitnessPin = normalizeCounterPin(witnessPin);
  if (!normalizedRecorderPin || !normalizedWitnessPin) {
    throw new Error("Recorder and witness must each enter their personal 4-digit counter PIN.");
  }
  return {
    recorderMemberId: recorderId,
    witnessMemberId: witnessId,
    recorderPin: normalizedRecorderPin,
    witnessPin: normalizedWitnessPin,
  };
}

export function buildNewConvertProfileTags(existingTags = [], newConvert = false) {
  const tags = Array.isArray(existingTags) ? existingTags : [];
  const normalized = tags.map((tag) => String(tag || "").trim().toLowerCase()).filter(Boolean);
  const unique = [...new Set(["member", ...normalized])];
  if (newConvert && !unique.includes("new_convert")) unique.push("new_convert");
  return unique;
}

export function normalizeDecisionDate(value, fallbackDate) {
  const candidate = String(value || "").trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(candidate)) return candidate;
  const fallback = String(fallbackDate || "").trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(fallback) ? fallback : null;
}

// A personal PIN made for someone (several ushers set up in one step). Never an easy one: not one digit four times
// (0000), not a run up or down (1234, 4321). `pick` returns a whole number from 0 to 9999; injected so it can be tested.
export function isWeakCounterPin(pin) {
  const text = String(pin || "");
  if (!/^\d{4}$/.test(text)) return true;
  if (/^(\d)\1{3}$/.test(text)) return true;
  const d = text.split("").map(Number);
  const up = d.every((n, i) => i === 0 || n === d[i - 1] + 1);
  const down = d.every((n, i) => i === 0 || n === d[i - 1] - 1);
  return up || down;
}

export function makeCounterPin(pick) {
  for (let tries = 0; tries < 50; tries += 1) {
    const pin = String(Math.trunc(Number(pick())) % 10000).padStart(4, "0");
    if (!isWeakCounterPin(pin)) return pin;
  }
  throw new Error("Could not make a PIN.");
}
