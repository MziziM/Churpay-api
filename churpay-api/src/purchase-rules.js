// Purchase rules (founder 2026-10-27): who must say yes and how many quotes, by amount. Pure, so the portal, the API
// and the tests read the same rules. The amounts are each church's own (church_purchase_settings).

export const PURCHASE_DEFAULTS = Object.freeze({ quoteFrom: 2000, pastorFrom: 10000, councilFrom: 20000 });
export const PURCHASE_ADDON = Object.freeze({ code: "PURCHASE", monthlyCents: 19900, annualCents: 199000 });

export function purchaseSettings(row = null) {
  const pick = (v, d) => (Number.isFinite(Number(v)) && Number(v) >= 0 ? Number(v) : d);
  return {
    quoteFrom: pick(row?.quote_from ?? row?.quoteFrom, PURCHASE_DEFAULTS.quoteFrom),
    pastorFrom: pick(row?.pastor_from ?? row?.pastorFrom, PURCHASE_DEFAULTS.pastorFrom),
    councilFrom: pick(row?.council_from ?? row?.councilFrom, PURCHASE_DEFAULTS.councilFrom),
  };
}

/** Quotes a purchase of this amount needs: one under the first step, three from it. */
export function quotesNeeded(amount, settings = PURCHASE_DEFAULTS) {
  return Number(amount) >= purchaseSettings(settings).quoteFrom ? 3 : 1;
}

/** The people who must say yes, in order. */
export function approvalSteps(amount, settings = PURCHASE_DEFAULTS) {
  const s = purchaseSettings(settings);
  const a = Number(amount) || 0;
  const steps = ["TREASURER"];
  if (a >= s.pastorFrom) steps.push("PASTOR");
  if (a >= s.councilFrom) steps.push("COUNCIL");
  return steps;
}

export const STEP_LABELS = Object.freeze({ TREASURER: "Treasurer", PASTOR: "Pastor", COUNCIL: "Council or committee" });

// Who may give each step's yes. A church with no pastor login lets an admin give the pastor's yes.
const STEP_ROLES = Object.freeze({
  TREASURER: ["finance", "accountant", "admin"],
  PASTOR: ["pastor"],
  COUNCIL: ["admin", "pastor"],
});
export function rolesForStep(step, { churchHasPastor = true } = {}) {
  if (step === "PASTOR" && !churchHasPastor) return ["pastor", "admin"];
  return STEP_ROLES[step] || [];
}

/** The first step still waiting, given the steps already approved. */
export function nextStep(amount, approvedSteps = [], settings = PURCHASE_DEFAULTS) {
  const done = new Set(approvedSteps);
  return approvalSteps(amount, settings).find((s) => !done.has(s)) || null;
}

/**
 * An order split to stay under a limit: the other recent asks to the same supplier (last 30 days, not rejected or
 * cancelled) plus this one reach a step that this one alone does not. Returns a sentence for the approvers, or "".
 */
export function splitWarning(amount, recentToSameSupplier = [], settings = PURCHASE_DEFAULTS) {
  const s = purchaseSettings(settings);
  const others = recentToSameSupplier.reduce((sum, r) => sum + (Number(r.amount) || 0), 0);
  if (!others) return "";
  const total = others + (Number(amount) || 0);
  const alone = approvalSteps(amount, s).length;
  const together = approvalSteps(total, s).length;
  const quotesAlone = quotesNeeded(amount, s);
  const quotesTogether = quotesNeeded(total, s);
  if (together <= alone && quotesTogether <= quotesAlone) return "";
  const n = recentToSameSupplier.length;
  const who = approvalSteps(total, s).map((x) => "the " + STEP_LABELS[x].toLowerCase());
  const needs = together > alone ? (who.length > 1 ? who.slice(0, -1).join(", ") + " and " + who[who.length - 1] : who[0]) + " to approve" : "three quotes";
  const totalText = "R" + Math.round(total).toLocaleString("en-ZA").replace(/[\u00a0\u202f,]/g, " ");
  return `${n} other ${n === 1 ? "ask" : "asks"} to this supplier in the last 30 days ${n === 1 ? "brings" : "bring"} the total to ${totalText}, which needs ${needs}.`;
}

export function formatRef(prefix, year, n) {
  return `${prefix}-${year}-${String(n).padStart(4, "0")}`;
}

/** An invoice that differs from the order by more than 5% stops for a look before it is paid. */
export function invoiceDiffers(orderAmount, invoiceAmount, tolerance = 0.05) {
  const o = Number(orderAmount) || 0, i = Number(invoiceAmount) || 0;
  if (!o || !i) return false;
  return Math.abs(i - o) / o > tolerance + 1e-9;
}
