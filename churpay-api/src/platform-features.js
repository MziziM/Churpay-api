import { DEFAULT_PLATFORM_FEE_TIER_CODE, normalizePlatformFeeTierCode, PLATFORM_FEE_TIERS } from "./platform-fees.js";

export const PLATFORM_TIER_FEATURES = Object.freeze({
  STARTER: Object.freeze({
    code: "STARTER",
    label: "Starter",
    summary: "Basic giving records and simple finance for churches with up to 99 members.",
    features: Object.freeze([
      "0-99 members",
      "Basic giving records",
      "QR giving links",
      "Receipts",
      "Member directory",
      "Simple finance overview",
      "Basic statements and exports",
      "Projects",
      "Church jobs",
      "Pledge and commitment tracking",
      "Section 18A certificate workflow",
    ]),
  }),
  GROWTH: Object.freeze({
    code: "GROWTH",
    label: "Growth",
    summary: "Everything in Starter, plus day-to-day operations for churches with 100-499 members.",
    features: Object.freeze([
      "100-499 members",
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
      "Care and prayer",
      "Attendance",
      "Volunteer teams",
      "Broadcasts",
    ]),
  }),
  CHURCH_PLUS: Object.freeze({
    code: "CHURCH_PLUS",
    label: "Church+",
    summary: "Everything in Growth, plus governance, compliance, and capacity for churches with 500+ members.",
    features: Object.freeze([
      "500+ members",
      "Everything in Growth",
      "Expense audit history",
      "Governance review tools",
      "Advanced finance exports",
      "Higher messaging allowance",
      "Priority onboarding",
      "Priority support",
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
export const PLATFORM_TIER_MEMBER_LIMITS = Object.freeze({
  STARTER: Object.freeze({ min: 0, max: 99, label: "0-99 members", upgradeTo: "Growth" }),
  GROWTH: Object.freeze({ min: 100, max: 499, label: "100-499 members", upgradeTo: "Church+" }),
  CHURCH_PLUS: Object.freeze({ min: 500, max: null, label: "500+ members", upgradeTo: null }),
  ENTERPRISE: Object.freeze({ min: 500, max: null, label: "500+ members", upgradeTo: null }),
});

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

export function platformTierSupportsChurchPlusFinance(value) {
  return platformTierAtLeast(value, "CHURCH_PLUS");
}

export function readPlatformTierMemberLimit(value) {
  const tierCode = normalizePlatformFeeTierCode(value);
  return PLATFORM_TIER_MEMBER_LIMITS[tierCode] || PLATFORM_TIER_MEMBER_LIMITS[DEFAULT_PLATFORM_FEE_TIER_CODE];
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
      memberLimit: readPlatformTierMemberLimit(tierCode),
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
    memberLimit: readPlatformTierMemberLimit(tier.code),
    features: [...tier.features],
    entitlements: {
      churchLife: platformTierSupportsChurchLife(tier.code),
      payroll: platformTierSupportsPayroll(tier.code),
      advancedFinance: platformTierSupportsAdvancedFinance(tier.code),
      churchPlusFinance: platformTierSupportsChurchPlusFinance(tier.code),
    },
    tiers: serializePlatformTierCatalog(tier.code),
  };
}
