const EXTERNAL_DONOR_SOURCES = new Set(["PUBLIC_GIVE", "SHARE_LINK", "EXTERNAL_GIVE"]);
const EXTERNAL_DONOR_PAYER_TYPES = new Set(["visitor", "on_behalf", "donor"]);

function normalizeSource(value) {
  return String(value || "").trim().toUpperCase();
}

export function shouldTrackExternalDonorIntent(intent) {
  const source = normalizeSource(intent?.source);
  const payerType = String(intent?.payer_type || "").trim().toLowerCase();
  if (payerType === "anonymous" || payerType === "unattributed" || payerType === "member") return false;
  return EXTERNAL_DONOR_SOURCES.has(source) || EXTERNAL_DONOR_PAYER_TYPES.has(payerType);
}
