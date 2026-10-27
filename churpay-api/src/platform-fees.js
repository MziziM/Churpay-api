export const PLATFORM_FEE_TIERS = Object.freeze({
  STARTER: Object.freeze({
    code: "STARTER",
    label: "Starter",
    fixed: 2.5,
    pct: 0.015,
    display: "R2.50 + 1.5%, at most R25",
  }),
  // members pay nothing on the paid plans (founder 2026-10-27); the church's subscription covers Churpay
  GROWTH: Object.freeze({
    code: "GROWTH",
    label: "Growth",
    fixed: 0,
    pct: 0,
    display: "No fee for members",
  }),
  CHURCH_PLUS: Object.freeze({
    code: "CHURCH_PLUS",
    label: "Church+",
    fixed: 0,
    pct: 0,
    display: "No fee for members",
  }),
  ENTERPRISE: Object.freeze({
    code: "ENTERPRISE",
    label: "Large church",
    fixed: 0,
    pct: 0,
    display: "No fee for members",
  }),
});

// The member's fee on one gift (founder 2026-10-22: "R25 cap on every plan plus no R2.50 on gifts under R50"): the
// tier's R2.50 + percentage, without the R2.50 below R50 so small offerings pay only the percentage, and never more
// than R25 however much is given. Every place that charges or quotes the fee uses this.
export const PLATFORM_FEE_CAP = 25;
export const PLATFORM_FEE_FIXED_FROM = 50;
export function platformFeeFixedFor(amount, cfg) {
  return Number(amount) < PLATFORM_FEE_FIXED_FROM ? 0 : Number(cfg?.fixed || 0);
}
export function platformFeeFor(amount, cfg) {
  const value = Number(amount);
  if (!Number.isFinite(value) || value <= 0) return 0;
  const fee = Math.min(platformFeeFixedFor(value, cfg) + value * Number(cfg?.pct || 0), PLATFORM_FEE_CAP);
  return Math.round(fee * 100) / 100;
}

export const DEFAULT_PLATFORM_FEE_TIER_CODE = "STARTER";
export const DEFAULT_PLATFORM_FEE_FIXED = PLATFORM_FEE_TIERS[DEFAULT_PLATFORM_FEE_TIER_CODE].fixed;
export const DEFAULT_PLATFORM_FEE_PCT = PLATFORM_FEE_TIERS[DEFAULT_PLATFORM_FEE_TIER_CODE].pct;

export function normalizePlatformFeeTierCode(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/[\s-]+/g, "_")
    .replace(/\+/g, "_PLUS");
  if (key === "CHURCHPLUS" || key === "GROWTH_PLUS") return "CHURCH_PLUS";
  return Object.prototype.hasOwnProperty.call(PLATFORM_FEE_TIERS, key) ? key : DEFAULT_PLATFORM_FEE_TIER_CODE;
}

export function readPlatformFeeConfigForTier(value, env = process.env, options = {}) {
  const tierCode = normalizePlatformFeeTierCode(value);
  const tier = PLATFORM_FEE_TIERS[tierCode] || PLATFORM_FEE_TIERS[DEFAULT_PLATFORM_FEE_TIER_CODE];
  const allowEnvOverride = options?.allowEnvOverride !== false;
  const fixed = Number(allowEnvOverride ? env.PLATFORM_FEE_FIXED ?? tier.fixed : tier.fixed);
  const pct = Number(allowEnvOverride ? env.PLATFORM_FEE_PCT ?? tier.pct : tier.pct);
  return {
    tierCode: tier.code,
    tierLabel: tier.label,
    tierDisplay: tier.display,
    fixed: Number.isFinite(fixed) ? fixed : DEFAULT_PLATFORM_FEE_FIXED,
    pct: Number.isFinite(pct) ? pct : DEFAULT_PLATFORM_FEE_PCT,
  };
}

export function readPlatformFeeConfig(env = process.env) {
  return readPlatformFeeConfigForTier(env.PLATFORM_FEE_TIER, env, { allowEnvOverride: true });
}

export async function resolveChurchPlatformFeeConfig(db, churchId, env = process.env) {
  const id = String(churchId || "").trim();
  if (!id) return readPlatformFeeConfig(env);
  try {
    const row = await db.oneOrNone("select platform_fee_tier from churches where id=$1 limit 1", [id]);
    return readPlatformFeeConfigForTier(row?.platform_fee_tier, env, { allowEnvOverride: false });
  } catch (err) {
    if (err?.code === "42703" || err?.code === "42P01") return readPlatformFeeConfig(env);
    throw err;
  }
}
