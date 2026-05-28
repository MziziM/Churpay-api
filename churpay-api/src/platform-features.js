import { DEFAULT_PLATFORM_FEE_TIER_CODE, normalizePlatformFeeTierCode, PLATFORM_FEE_TIERS } from "./platform-fees.js";

export const PLATFORM_TIER_FEATURES = Object.freeze({
  STARTER: Object.freeze({
    code: "STARTER",
    label: "Starter",
    summary: "Basic giving records and simple finance for churches starting with Churpay.",
    features: Object.freeze([
      "Basic giving records",
      "QR giving links",
      "Receipts",
      "Member directory",
      "Simple finance overview",
      "Basic statements and exports",
    ]),
  }),
  GROWTH: Object.freeze({
    code: "GROWTH",
    label: "Growth",
    summary: "Everything in Starter, plus day-to-day church accounting, payroll, recurring giving, projects, and church life tools.",
    features: Object.freeze([
      "Everything in Starter",
      "Edit and void expenses",
      "Cash giving verification",
      "Record other income",
      "Recurring giving overview",
      "Recurring giving",
      "Saved cards",
      "Bank statement import",
      "Budgets",
      "Payroll",
      "Expense receipt attachments",
      "Annual financial summary",
      "Projects",
      "Care and prayer",
      "Attendance",
      "Volunteer teams",
      "Broadcasts",
    ]),
  }),
  CHURCH_PLUS: Object.freeze({
    code: "CHURCH_PLUS",
    label: "Church+",
    summary: "Everything in Growth, plus governance and advanced finance for larger churches and teams.",
    features: Object.freeze([
      "Everything in Growth",
      "Payroll",
      "Audit log UI",
      "Bank reconciliation view",
      "Expense approval workflow",
      "Pledge and commitment tracking",
      "Audit exports",
      "Advanced exports",
      "Larger operating limits",
      "Priority onboarding",
    ]),
  }),
  ENTERPRISE: Object.freeze({
    code: "ENTERPRISE",
    label: "Enterprise",
    summary: "Everything in Church+, plus custom reporting, migration, and support for large churches and networks.",
    features: Object.freeze([
      "Everything in Church+",
      "Payroll",
      "VAT input tracking when needed",
      "Custom report packs",
      "Migration support",
      "Custom onboarding",
      "Dedicated support",
      "Negotiated fees",
      "Multi-church reporting later",
    ]),
  }),
});

const PLATFORM_TIER_ORDER = Object.freeze(["STARTER", "GROWTH", "CHURCH_PLUS", "ENTERPRISE"]);
const VISIBLE_PLATFORM_TIER_ORDER = Object.freeze(["STARTER", "GROWTH", "CHURCH_PLUS"]);

export function platformTierRank(value) {
  const tierCode = normalizePlatformFeeTierCode(value);
  const rank = PLATFORM_TIER_ORDER.indexOf(tierCode);
  return rank >= 0 ? rank : PLATFORM_TIER_ORDER.indexOf(DEFAULT_PLATFORM_FEE_TIER_CODE);
}

export function platformTierAtLeast(value, minimumValue) {
  return platformTierRank(value) >= platformTierRank(minimumValue);
}

export function platformTierSupportsChurchLife(value) {
  return platformTierAtLeast(value, "GROWTH");
}

export function platformTierSupportsPayroll(value) {
  return platformTierAtLeast(value, "GROWTH");
}

export function platformTierSupportsAdvancedFinance(value) {
  return platformTierAtLeast(value, "GROWTH");
}

export function readPlatformTierFeatures(value) {
  const tierCode = normalizePlatformFeeTierCode(value);
  return PLATFORM_TIER_FEATURES[tierCode] || PLATFORM_TIER_FEATURES[DEFAULT_PLATFORM_FEE_TIER_CODE];
}

export function serializePlatformTierCatalog(activeTierValue = DEFAULT_PLATFORM_FEE_TIER_CODE) {
  const activeTierCode = normalizePlatformFeeTierCode(activeTierValue);
  const tierOrder = VISIBLE_PLATFORM_TIER_ORDER.includes(activeTierCode)
    ? VISIBLE_PLATFORM_TIER_ORDER
    : [...VISIBLE_PLATFORM_TIER_ORDER, activeTierCode];
  return tierOrder.map((tierCode) => {
    const featureTier = PLATFORM_TIER_FEATURES[tierCode];
    const feeTier = PLATFORM_FEE_TIERS[tierCode];
    return {
      code: featureTier.code,
      label: featureTier.label,
      summary: featureTier.summary,
      feeDisplay: feeTier?.display || "",
      active: tierCode === activeTierCode,
      features: [...featureTier.features],
    };
  });
}

export function serializePlatformTierEntitlements(activeTierValue = DEFAULT_PLATFORM_FEE_TIER_CODE) {
  const tier = readPlatformTierFeatures(activeTierValue);
  const feeTier = PLATFORM_FEE_TIERS[tier.code] || PLATFORM_FEE_TIERS[DEFAULT_PLATFORM_FEE_TIER_CODE];
  return {
    code: tier.code,
    label: tier.label,
    summary: tier.summary,
    feeDisplay: feeTier?.display || "",
    features: [...tier.features],
    tiers: serializePlatformTierCatalog(tier.code),
  };
}
