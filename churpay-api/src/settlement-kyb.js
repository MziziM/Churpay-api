const GENERIC_NAME_TOKENS = new Set([
  "the",
  "of",
  "and",
  "church",
  "ministry",
  "ministries",
  "assembly",
  "assemblies",
  "congregation",
  "community",
  "international",
  "sa",
  "south",
  "africa",
  "npo",
  "npc",
  "pty",
  "ltd",
  "limited",
  "trust",
  "account",
  "business",
  "enterprise",
  "enterprises",
  "entrepreneurship",
  "trading",
  "ta",
]);

function normalizeText(value) {
  return String(value || "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function compactName(value) {
  return normalizeText(value).replace(/\s+/g, "");
}

function significantTokens(value) {
  return normalizeText(value)
    .split(/\s+/)
    .filter((token) => token && !GENERIC_NAME_TOKENS.has(token));
}

export function validateChurchSettlementAccountName({ churchName, accountName } = {}) {
  const church = normalizeText(churchName);
  const account = normalizeText(accountName);
  if (!church) {
    return { ok: false, code: "CHURCH_NAME_REQUIRED", reason: "Church name is required for settlement KYB." };
  }
  if (!account) {
    return {
      ok: false,
      code: "SETTLEMENT_ACCOUNT_NAME_REQUIRED",
      reason: "Settlement account holder name is required for KYB.",
    };
  }

  const churchCompact = compactName(church);
  const accountCompact = compactName(account);
  if (churchCompact && accountCompact && (accountCompact.includes(churchCompact) || churchCompact.includes(accountCompact))) {
    return { ok: true };
  }

  const churchTokens = new Set(significantTokens(church));
  const accountTokens = new Set(significantTokens(account));
  const overlap = [...churchTokens].filter((token) => accountTokens.has(token));
  const requiredOverlap = Math.min(2, churchTokens.size, accountTokens.size);
  if (requiredOverlap > 0 && overlap.length >= requiredOverlap) return { ok: true };

  return {
    ok: false,
    code: "SETTLEMENT_ACCOUNT_NAME_MISMATCH",
    reason: "Settlement account holder must clearly match the church or ministry name before payments can be approved.",
    churchName: String(churchName || "").trim(),
    accountName: String(accountName || "").trim(),
  };
}
