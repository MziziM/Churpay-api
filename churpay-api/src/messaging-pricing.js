// WhatsApp + SMS messages a church may send each month. It is a cap, not a meter: at the limit, WhatsApp and
// SMS pause until the 1st (members still get the app notification) except the essential messages in messaging-cap.js.
// Enterprise is not sold for now (founder 2026-09-24), so it gets Church+'s cap rather than unlimited.
// Sized from Twilio's real bill (Sept 2026: ~$0.026, about R0.46, per WhatsApp) so a full month stays under ~30%
// of the plan price: 50 ≈ R23 on free Starter, 300 ≈ R140 of R499 Growth, 1,000 ≈ R460 of R1,499 Church+.
export const MESSAGING_TIER_ALLOWANCES = Object.freeze({
  STARTER: 50,
  GROWTH: 300,
  CHURCH_PLUS: 1000,
  ENTERPRISE: 1000,
});

// Always sent, even at the cap: proof of a gift or ticket, and child-safety messages at check-in and pickup.
export const ESSENTIAL_MESSAGE_TEMPLATES = Object.freeze(["giving_receipt", "event_ticket", "checkin_confirm", "pickup_collected_notice"]);

export function isEssentialMessage(templateKey) {
  return ESSENTIAL_MESSAGE_TEMPLATES.includes(String(templateKey || "").trim().toLowerCase());
}

// Extra messages a church buys once its plan's messages run out: paid at once, never expire (founder 2026-09-24).
// About R0.60-0.69 a message against Twilio's ~R0.46.
export const MESSAGE_PACKS = Object.freeze({
  MESSAGES_100: Object.freeze({ code: "MESSAGES_100", units: 100, priceCents: 6900, label: "100 extra messages" }),
  MESSAGES_500: Object.freeze({ code: "MESSAGES_500", units: 500, priceCents: 29900, label: "500 extra messages" }),
});

export function messagePack(code) {
  return MESSAGE_PACKS[String(code || "").trim().toUpperCase()] || null;
}

export const OVERAGE_RATE_ZAR = 0.45;

// Measured September 2026: Twilio's bill put a WhatsApp message at about $0.026 (R0.46, Meta's conversation fee
// included) and its price list puts an SMS to any South African network at $0.1355 (about R2.40).
export const PROVIDER_COSTS_ZAR = Object.freeze({
  WHATSAPP_UTILITY: 0.46,
  WHATSAPP_MARKETING: 0.7,
  WHATSAPP_AUTH: 0.46,
  WHATSAPP_SERVICE: 0,
  SMS_SA: 2.4,
  IN_APP: 0,
});

// An SMS costs about four WhatsApp messages, so it uses four of a church's messages (plan and bought alike).
// Founder 2026-09-27. SMS only goes out when WhatsApp could not be sent (messaging-router.js dispatches in order).
export const SMS_UNITS = 4;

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
  // the church's plan sets the cap; a higher messaging tier set by the owner can raise it, never lower it
  const plan = MESSAGING_TIER_ALLOWANCES[normalizeMessagingTier(church.platform_fee_tier || church.platformFeeTier)];
  const extra = MESSAGING_TIER_ALLOWANCES[normalizeMessagingTier(church.messaging_tier || church.messagingTier)];
  return Math.max(plan, extra);
}

export function unitsFromCounters({ whatsappUtility, whatsappMarketing, sms, inApp } = {}) {
  return (Number(whatsappUtility) || 0) + (Number(whatsappMarketing) || 0) + (Number(sms) || 0) * SMS_UNITS;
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
