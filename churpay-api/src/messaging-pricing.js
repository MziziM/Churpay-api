export const MESSAGING_TIER_ALLOWANCES = Object.freeze({
  STARTER: 200,
  GROWTH: 2000,
  CHURCH_PLUS: 7000,
  ENTERPRISE: null,
});

export const OVERAGE_RATE_ZAR = 0.45;

export const PROVIDER_COSTS_ZAR = Object.freeze({
  WHATSAPP_UTILITY: 0.18,
  WHATSAPP_MARKETING: 0.7,
  WHATSAPP_AUTH: 0.18,
  WHATSAPP_SERVICE: 0,
  SMS_SA: 0.9,
  IN_APP: 0,
});

export function normalizeMessagingTier(value) {
  const tier = String(value || "").trim().toUpperCase();
  if (Object.prototype.hasOwnProperty.call(MESSAGING_TIER_ALLOWANCES, tier)) return tier;
  return "STARTER";
}

export function resolveAllowance(church = {}) {
  const override =
    church.messaging_allowance_override ??
    church.messagingAllowanceOverride ??
    church.messagingAllowance ??
    null;
  if (override !== null && override !== undefined && String(override).trim() !== "") {
    const parsed = Number(override);
    if (Number.isFinite(parsed) && parsed >= 0) return Math.trunc(parsed);
  }
  return MESSAGING_TIER_ALLOWANCES[normalizeMessagingTier(church.messaging_tier || church.messagingTier)];
}

export function unitsFromCounters({ whatsappUtility, whatsappMarketing, sms, inApp } = {}) {
  return (Number(whatsappUtility) || 0) + (Number(whatsappMarketing) || 0) + (Number(sms) || 0);
}

export function calcOverage(units, allowance) {
  if (allowance == null) return { overageUnits: 0, overageAmount: 0 };
  const over = Math.max(0, (Number(units) || 0) - (Number(allowance) || 0));
  return {
    overageUnits: over,
    overageAmount: +(over * OVERAGE_RATE_ZAR).toFixed(2),
  };
}

export function providerCostForMessage({ channel, conversationType } = {}) {
  const normalizedChannel = String(channel || "").trim().toUpperCase();
  const normalizedType = String(conversationType || "").trim().toUpperCase();
  if (normalizedChannel === "SMS") return PROVIDER_COSTS_ZAR.SMS_SA;
  if (normalizedChannel === "IN_APP") return PROVIDER_COSTS_ZAR.IN_APP;
  if (normalizedChannel === "WHATSAPP") {
    return PROVIDER_COSTS_ZAR[`WHATSAPP_${normalizedType}`] ?? PROVIDER_COSTS_ZAR.WHATSAPP_UTILITY;
  }
  return 0;
}
