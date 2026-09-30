// Branch pricing (founder 2026-09-26, from the branches plan): Growth includes the main branch plus 1, Church+ the
// main branch plus 3; each branch beyond that is R149 a month (R1,490 on an annual plan, like the plans' own
// ten-months-for-twelve). A branch here is an active row in church_campuses; a church with none pays nothing extra.
import { db } from "./db.js";
import { payrollStaffUnitCents } from "./payroll-pricing.js";

export const BRANCH_ADDON_MONTHLY_CENTS = 14900;
export const BRANCH_ADDON_ANNUAL_CENTS = 149000;

/** Branches a plan includes (the main branch counts as one). */
export function includedBranchesForPlan(planCode) {
  const code = String(planCode || "").toUpperCase();
  if (code.startsWith("CHURCH_PLUS")) return 4;
  if (code.startsWith("GROWTH")) return 2;
  return 1;
}

export function branchAddonUnitCents(planCode) {
  return String(planCode || "").toUpperCase().endsWith("_ANNUAL") ? BRANCH_ADDON_ANNUAL_CENTS : BRANCH_ADDON_MONTHLY_CENTS;
}

/** What a number of active branches costs on a plan, per billing period of that plan. */
export function branchAddonFor(planCode, activeBranches) {
  const included = includedBranchesForPlan(planCode);
  const extra = Math.max(0, Math.trunc(Number(activeBranches) || 0) - included);
  const unitCents = branchAddonUnitCents(planCode);
  return { activeBranches: Math.max(0, Math.trunc(Number(activeBranches) || 0)), included, extra, unitCents, addonCents: extra * unitCents };
}

export async function countActiveBranches(churchId, client = db) {
  try {
    const row = await client.one(`select count(*)::int as n from church_campuses where church_id = $1 and status = 'ACTIVE'`, [churchId]);
    return Number(row.n || 0);
  } catch (err) {
    if (err?.code === "42P01") return 0;
    throw err;
  }
}

/** The church's branch charge on its current (or a given) plan. */
export async function churchBranchAddon(churchId, planCode, client = db) {
  return branchAddonFor(planCode, await countActiveBranches(churchId, client));
}

/**
 * Amounts a card renewal may legitimately arrive at: the plan's price or the church's agreed price, each with any
 * number of extra branches and extra payroll staff (the branch count can change between the plan being set and a renewal). Anything else
 * is still refused as a mismatch.
 */
export async function acceptableSubscriptionAmountsCents(churchId, planCode, planPriceCents, client = db) {
  const bases = new Set([Math.trunc(Number(planPriceCents) || 0)]);
  try {
    const sub = await client.oneOrNone(`select price_cents from church_subscriptions where church_id = $1 order by updated_at desc nulls last limit 1`, [churchId]);
    const agreed = Math.trunc(Number(sub?.price_cents) || 0);
    if (agreed > 0) bases.add(agreed);
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") throw err;
  }
  const unit = branchAddonUnitCents(planCode);
  const staff = payrollStaffUnitCents(planCode);
  const out = new Set();
  for (const base of bases) for (let k = 0; k <= 30; k += 1) for (let j = 0; j <= 200; j += 1) out.add(base + k * unit + j * staff);
  return out;
}
