// Purchase rules (founder 2026-10-27): who must say yes and how many quotes, by amount. Pure, so the portal, the API
// and the tests read the same rules. The amounts are each church's own (church_purchase_settings).

export const PURCHASE_DEFAULTS = Object.freeze({ quoteFrom: 2000, pastorFrom: 10000, councilFrom: 20000, tolerancePct: 5, budgetBlock: false });
export const PURCHASE_ADDON = Object.freeze({ code: "PURCHASE", monthlyCents: 19900, annualCents: 199000 });

export function purchaseSettings(row = null) {
  const pick = (v, d) => (Number.isFinite(Number(v)) && Number(v) >= 0 ? Number(v) : d);
  return {
    quoteFrom: pick(row?.quote_from ?? row?.quoteFrom, PURCHASE_DEFAULTS.quoteFrom),
    pastorFrom: pick(row?.pastor_from ?? row?.pastorFrom, PURCHASE_DEFAULTS.pastorFrom),
    councilFrom: pick(row?.council_from ?? row?.councilFrom, PURCHASE_DEFAULTS.councilFrom),
    // how far the supplier's invoice may differ from the order before the treasurer must accept it (each church's own)
    tolerancePct: Math.min(25, pick(row?.tolerance_pct ?? row?.tolerancePct, PURCHASE_DEFAULTS.tolerancePct)),
    // a church can choose to stop an ask over its budget line instead of only marking it "Over budget"
    budgetBlock: (row?.budget_block ?? row?.budgetBlock) === true,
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

/**
 * Who must say yes to a change of a sent order (finance gaps step 3, founder 2026-11-10). A bigger order goes through
 * the steps for its new total again, so a R9 000 order cannot grow to R30 000 past the council; a smaller one, or the
 * same amount with other details, needs the treasurer only.
 */
export function changeSteps(oldAmount, newAmount, settings = PURCHASE_DEFAULTS) {
  return Number(newAmount) > Number(oldAmount) ? approvalSteps(newAmount, settings) : ["TREASURER"];
}

export function nextChangeStep(oldAmount, newAmount, approvedSteps = [], settings = PURCHASE_DEFAULTS) {
  const done = new Set(approvedSteps);
  return changeSteps(oldAmount, newAmount, settings).find((s) => !done.has(s)) || null;
}

/** An order can change until the supplier's invoice is in; after that the invoice match (5%) takes over. */
export function orderCanChange(order) {
  return !!order && ["SENT", "RECEIVED"].includes(String(order.status || "")) && !order.invoice_number && !order.invoiceNumber;
}

export const DEFAULT_PAYMENT_TERMS_DAYS = 30;

/** "PO-2026-0014" → "PO-2026-0014 rev 2" once changed. */
export function orderLabel(poNumber, revision = 0) {
  return Number(revision) > 0 ? `${poNumber} rev ${Number(revision)}` : String(poNumber || "");
}

/** Ageing buckets for what the church owes: days past the due date (negative = not yet due). */
export const OWED_BUCKETS = Object.freeze([
  { key: "notDue", label: "Not yet due" },
  { key: "d30", label: "1–30 days late" },
  { key: "d60", label: "31–60 days late" },
  { key: "d90", label: "61–90 days late" },
  { key: "over90", label: "More than 90 days late" },
]);
export function owedBucket(daysLate) {
  const d = Number(daysLate) || 0;
  if (d <= 0) return "notDue";
  if (d <= 30) return "d30";
  if (d <= 60) return "d60";
  if (d <= 90) return "d90";
  return "over90";
}

// ---- Step 4 (founder 2026-11-10): standing orders and contracts ----

/** Calendar months a standing order covers, counting the first and last month (1 Jan–31 Dec = 12). */
export function monthsCovered(startsOn, endsOn) {
  const a = String(startsOn || "").slice(0, 10).split("-").map(Number);
  const b = String(endsOn || "").slice(0, 10).split("-").map(Number);
  if (a.length !== 3 || b.length !== 3 || a.some((n) => !n) || b.some((n) => !n)) return 0;
  const months = (b[0] - a[0]) * 12 + (b[1] - a[1]) + 1;
  return Math.max(0, months);
}

/** A standing order is approved once, by the most it can spend over its whole term. */
export function standingTotal(monthlyLimit, startsOn, endsOn) {
  return Math.round((Number(monthlyLimit) || 0) * monthsCovered(startsOn, endsOn) * 100) / 100;
}

/** What is left this month; an order above it must be asked for in the ordinary way. */
export function standingRoom(monthlyLimit, usedThisMonth) {
  return Math.max(0, Math.round(((Number(monthlyLimit) || 0) - (Number(usedThisMonth) || 0)) * 100) / 100);
}

/** The day the church must act on a contract: its end, less the notice the other side needs. */
export function contractActBy(endsOn, noticeDays = 30) {
  if (!/^\d{4}-\d{2}-\d{2}/.test(String(endsOn || ""))) return null;
  const d = new Date(String(endsOn).slice(0, 10) + "T00:00:00Z");
  d.setUTCDate(d.getUTCDate() - Math.max(0, Number(noticeDays) || 0));
  return d.toISOString().slice(0, 10);
}

/** ENDED (past its end), ACT_NOW (the notice day has come), SOON (within 30 days of it), OK, or OPEN (no end date). */
export function contractState({ endsOn, noticeDays = 30, status = "ACTIVE" } = {}, today = new Date().toISOString().slice(0, 10)) {
  if (status === "ENDED") return "ENDED";
  if (!endsOn) return "OPEN";
  const end = String(endsOn).slice(0, 10);
  if (end < today) return "ENDED";
  const act = contractActBy(end, noticeDays);
  if (act <= today) return "ACT_NOW";
  const soon = new Date(act + "T00:00:00Z"); soon.setUTCDate(soon.getUTCDate() - 30);
  return soon.toISOString().slice(0, 10) <= today ? "SOON" : "OK";
}

export const SUPPLIER_DOC_KINDS = Object.freeze({
  BANK_LETTER: "Bank letter",
  TAX_CLEARANCE: "Tax clearance (SARS)",
  BEE: "B-BBEE certificate",
  CIPC: "CIPC registration",
  OTHER: "Other document",
});

/** What is left on a budget line this month; null when the line has no budget. */
export function budgetLeft(budget, spent = 0, held = 0) {
  if (budget == null || !Number.isFinite(Number(budget))) return null;
  return Math.round((Number(budget) - (Number(spent) || 0) - (Number(held) || 0)) * 100) / 100;
}

// ---- Remaining gaps, batch B (founder 2026-11-10): credit notes and recurring expenses ----

/** What is still owed on an invoice after the supplier's credit notes. */
export function amountAfterCredits(invoiceAmount, creditTotal = 0) {
  return Math.max(0, Math.round(((Number(invoiceAmount) || 0) - (Number(creditTotal) || 0)) * 100) / 100);
}

/** The next day a recurring expense is due after `fromIso`: the same day of the month, 1, 3 or 12 months on. */
export function nextRecurringDate(fromIso, frequency = "MONTHLY", dayOfMonth = 1) {
  const [y, m] = String(fromIso).slice(0, 10).split("-").map(Number);
  const step = frequency === "YEARLY" ? 12 : frequency === "QUARTERLY" ? 3 : 1;
  const total = y * 12 + (m - 1) + step;
  const ny = Math.floor(total / 12), nm = (total % 12) + 1;
  const d = Math.min(28, Math.max(1, Number(dayOfMonth) || 1));
  return `${ny}-${String(nm).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
}

/** The first due day on or after `startIso` for that day of the month. */
export function firstRecurringDate(startIso, dayOfMonth = 1) {
  const s = String(startIso).slice(0, 10);
  const [y, m, d] = s.split("-").map(Number);
  const day = Math.min(28, Math.max(1, Number(dayOfMonth) || 1));
  if (d <= day) return `${y}-${String(m).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
  return nextRecurringDate(`${y}-${String(m).padStart(2, "0")}-01`, "MONTHLY", day);
}
