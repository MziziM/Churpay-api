// Moving a card subscriber onto its price with extra branches (branch pricing, founder 2026-09-26). Paystack renews
// a card subscription at a fixed plan amount, so the owner does this by hand from the owner portal: a new Paystack
// plan at the new amount, a new subscription on the same customer and saved card starting at the next renewal,
// the church pointed at it, then the old subscription switched off. Nothing is charged today.
import { db } from "./db.js";
import { churchSubscriptionPlanConfig, loadChurchSubscription } from "./church-subscriptions.js";
import { createPaystackPlan, disablePaystackSubscriptionByCode, fetchPaystackSubscription } from "./paystack-church.js";
import { paystackApi } from "./payments/paystack-gateway.js";
import { churchBranchAddon } from "./branch-pricing.js";
import { churchPayrollAddon } from "./payroll-pricing.js";

function fail(message, code, status = 409) {
  return Object.assign(new Error(message), { code, status });
}

/** What the church should pay each period now, and what its card subscription charges today. */
export async function branchPriceCheck(churchId) {
  const sub = await loadChurchSubscription(churchId);
  if (!sub) return { cardSubscription: false };
  const plan = churchSubscriptionPlanConfig(sub.planCode);
  const branches = await churchBranchAddon(churchId, plan.code);
  const payroll = await churchPayrollAddon(churchId, plan.code);
  const base = sub.priceOverrideActive && Number(sub.priceCents) > 0 ? Math.trunc(Number(sub.priceCents)) : plan.priceCents;
  const targetCents = base + branches.addonCents + payroll.addonCents;
  const code = String(sub.providerSubscriptionId || "").trim();
  const card = String(sub.provider || "").toLowerCase() === "paystack" && code.startsWith("SUB_");
  let chargingCents = null;
  if (card) {
    try {
      const ps = await fetchPaystackSubscription(code);
      chargingCents = Number.isFinite(Number(ps?.amount)) ? Math.trunc(Number(ps.amount)) : null;
    } catch (err) {
      console.error("[branch-billing] could not read the Paystack subscription", err?.message || err);
    }
  }
  return { cardSubscription: card, planCode: plan.code, baseCents: base, branches, payroll, targetCents, chargingCents, needsMove: card && chargingCents != null && chargingCents !== targetCents };
}

export async function applyBranchPriceToCardSubscription(churchId, { actor = null } = {}) {
  const sub = await loadChurchSubscription(churchId);
  const oldCode = String(sub?.providerSubscriptionId || "").trim();
  if (!sub || String(sub.provider || "").toLowerCase() !== "paystack" || !oldCode.startsWith("SUB_")) {
    throw fail("This church does not pay by card through Paystack. Its next invoice carries the branch and payroll charges by itself.", "NOT_CARD_SUBSCRIPTION");
  }
  const check = await branchPriceCheck(churchId);
  if (!check.needsMove) throw fail("The card subscription already charges the right amount.", "ALREADY_RIGHT");
  const old = await fetchPaystackSubscription(oldCode);
  const customer = old?.customer?.customer_code || old?.customer?.customerCode;
  const authorization = old?.authorization?.authorization_code || old?.authorization?.authorizationCode;
  const nextPayment = old?.next_payment_date || old?.nextPaymentDate;
  if (!customer || !authorization || !nextPayment) throw fail("Paystack did not return the saved card or next renewal date for this subscription.", "PAYSTACK_SUBSCRIPTION_INCOMPLETE", 502);

  const plan = churchSubscriptionPlanConfig(check.planCode);
  const created = await createPaystackPlan({
    name: `ChurPay ${plan.code.replace(/_/g, " ")} R ${(check.targetCents / 100).toFixed(2)}`,
    amountCents: check.targetCents,
    interval: plan.interval === "year" ? "annually" : "monthly",
    currency: plan.currency || "ZAR",
    description: `Churpay plan with ${check.branches.extra} extra branch${check.branches.extra === 1 ? "" : "es"} and ${check.payroll.extra} extra payroll employee${check.payroll.extra === 1 ? "" : "s"}.`,
  });
  const planCode = String(created?.plan_code || "").trim();
  if (!planCode) throw fail("Paystack did not create the new plan.", "PAYSTACK_PLAN_FAILED", 502);

  const made = await paystackApi("/subscription", { method: "POST", body: { customer, plan: planCode, authorization, start_date: nextPayment } });
  const newCode = String(made?.data?.subscription_code || "").trim();
  if (!newCode) throw fail("Paystack did not create the new subscription.", "PAYSTACK_SUBSCRIPTION_FAILED", 502);

  // point the church at the new subscription first, so the old one's "disabled" notice is not taken as a cancellation
  await db.none(`update church_subscriptions set provider_subscription_id = $2, updated_at = now() where church_id = $1 and provider_subscription_id = $3`, [churchId, newCode, oldCode]);
  try {
    await disablePaystackSubscriptionByCode(oldCode);
  } catch (err) {
    // both would renew: undo, so the church is never charged twice
    await disablePaystackSubscriptionByCode(newCode).catch(() => {});
    await db.none(`update church_subscriptions set provider_subscription_id = $2, updated_at = now() where church_id = $1 and provider_subscription_id = $3`, [churchId, oldCode, newCode]);
    throw fail(`Could not switch off the old subscription, so nothing was changed: ${err?.message || err}`, "PAYSTACK_DISABLE_FAILED", 502);
  }
  await db.none(
    `insert into church_branch_billing_changes (church_id, old_subscription_code, new_subscription_code, old_amount_cents, new_amount_cents, extra_branches, actor)
     values ($1,$2,$3,$4,$5,$6,$7)`,
    [churchId, oldCode, newCode, check.chargingCents, check.targetCents, check.branches.extra, actor]
  );
  return { oldCode, newCode, fromCents: check.chargingCents, toCents: check.targetCents, startsOn: nextPayment, extraBranches: check.branches.extra };
}
