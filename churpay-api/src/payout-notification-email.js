import { db } from "./db.js";
import { buildBrandedInfoEmail, formatEmailDateTime, normalizeWebBaseUrl } from "./email-branding.js";
import { sendEmail } from "./email-delivery.js";

const TEAL = "#0ba896";
const RED = "#c0392b";
const AMBER = "#b7791f";

function normalize(value) {
  return String(value || "").trim();
}

function parseEmailList(value) {
  const raw = Array.isArray(value) ? value.join(",") : String(value || "");
  const seen = new Set();
  return raw
    .split(/[,\s;]+/g)
    .map((item) => normalize(item).toLowerCase())
    .filter((item) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(item))
    .filter((item) => {
      if (seen.has(item)) return false;
      seen.add(item);
      return true;
    });
}

function formatAmount(value) {
  const num = Math.round(Number(value || 0) * 100) / 100;
  return `R ${Number.isFinite(num) ? num.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : "0.00"}`;
}

function firstPositiveAmount(...values) {
  for (const value of values) {
    if (value === null || typeof value === "undefined" || String(value).trim() === "") continue;
    const num = Number(value);
    if (Number.isFinite(num) && Math.abs(num) > 0.0001) return num;
  }
  return null;
}

function payoutDisplayAmount(payout = {}) {
  return (
    firstPositiveAmount(
      payout.netToChurchAmount,
      payout.net_to_church_amount,
      payout.grossProcessedAmount,
      payout.gross_processed_amount,
      payout.amountZar,
      payout.amount_zar
    ) || 0
  );
}

function payoutGrossAmount(payout = {}) {
  return (
    firstPositiveAmount(
      payout.grossProcessedAmount,
      payout.gross_processed_amount,
      payout.amountZar,
      payout.amount_zar,
      payout.netToChurchAmount,
      payout.net_to_church_amount
    ) || 0
  );
}

function formatOptionalAmount(value) {
  if (value === null || typeof value === "undefined" || String(value).trim() === "") return "—";
  const num = Math.round(Number(value) * 100) / 100;
  if (!Number.isFinite(num)) return "—";
  return formatAmount(num);
}

function portalUrl(path = "/admin/portal#giving/payouts") {
  const base = normalizeWebBaseUrl(process.env.ADMIN_PORTAL_URL || process.env.PUBLIC_API_BASE_URL || process.env.WEB_BASE_URL);
  return `${base}${path.startsWith("/") ? path : `/${path}`}`;
}

async function sendToMany(recipients, payload, superCopy = true) {
  const emails = parseEmailList(recipients);
  const superEmail = superCopy ? normalize(process.env.PAYOUT_NOTIFICATION_SUPER_ADMIN_EMAIL).toLowerCase() : "";
  const targets = [...emails];
  if (superEmail && !targets.includes(superEmail)) targets.push(superEmail);
  const results = [];
  for (const email of targets) {
    try {
      results.push(await sendEmail({ to: email, ...payload }));
    } catch (err) {
      console.error("[payout-email] delivery failed:", email, err?.message || err);
      results.push({ to: email, ok: false, error: err?.message || String(err) });
    }
  }
  return results;
}

export async function resolvePayoutRecipients(church = {}) {
  const overrideRecipients = parseEmailList(church.payout_email_recipients || church.payoutEmailRecipients);
  if (overrideRecipients.length) return overrideRecipients;
  if (!church?.id) return [];
  const rows = await db.any(
    `
    select email
    from members
    where church_id = $1
      and lower(coalesce(role,'')) = 'admin'
      and nullif(btrim(email), '') is not null
    order by created_at asc
    `,
    [church.id]
  );
  return parseEmailList(rows.map((row) => row.email));
}

export async function sendPayoutInitiatedEmail({ church = {}, payout = {}, recipients = null } = {}) {
  const resolvedRecipients = recipients || (await resolvePayoutRecipients(church));
  const displayAmount = payoutDisplayAmount(payout);
  const payload = buildBrandedInfoEmail({
    subject: `Your payout of ${formatAmount(displayAmount)} is on its way`,
    headline: "Payout On Its Way",
    intro: `${normalize(church.name) || "Your church"} has a Paystack payout being prepared for settlement.`,
    statusPill: "Payout initiated",
    details: [
      ["Church", normalize(church.name)],
      ["Amount", formatAmount(displayAmount)],
      ["Expected settlement", payout.settlementDate || payout.settlement_date || "T+1 to T+3 working days"],
      ["Bank", normalize(payout.bankName || payout.bank_name) || "Paystack settlement bank"],
      ["Account ending", normalize(payout.bankAccountLast4 || payout.bank_account_last4) || "—"],
    ].filter(([, value]) => value),
    actionLabel: "View Payouts",
    actionUrl: portalUrl("/admin/portal#giving/payouts"),
    accent: AMBER,
  });
  return sendToMany(resolvedRecipients, payload);
}

export async function sendPayoutSuccessEmail({ church = {}, payout = {}, recipients = null } = {}) {
  const resolvedRecipients = recipients || (await resolvePayoutRecipients(church));
  const displayAmount = payoutDisplayAmount(payout);
  const grossAmount = payoutGrossAmount(payout);
  const payload = buildBrandedInfoEmail({
    subject: `${formatAmount(displayAmount)} paid into your account ending ${normalize(payout.bankAccountLast4 || payout.bank_account_last4) || "your account"}`,
    headline: "Payout Paid",
    intro: `${normalize(church.name) || "Your church"} has received a Paystack settlement.`,
    statusPill: "Payout successful",
    details: [
      ["Church", normalize(church.name)],
      ["Gross payout", formatAmount(grossAmount)],
      ["Net to church", formatOptionalAmount(payout.netToChurchAmount ?? payout.net_to_church_amount ?? displayAmount)],
      ["Platform fee", formatAmount(payout.platformFeeAmount || payout.platform_fee_amount)],
      ["Settlement date", payout.settlementDate || payout.settlement_date || formatEmailDateTime(payout.settledAt || payout.settled_at)],
      ["Bank", normalize(payout.bankName || payout.bank_name) || "—"],
      ["Account ending", normalize(payout.bankAccountLast4 || payout.bank_account_last4) || "—"],
      ["Reference", normalize(payout.paystackTransferCode || payout.paystack_transfer_code) || "—"],
    ],
    actionLabel: "Open Payouts",
    actionUrl: portalUrl("/admin/portal#giving/payouts"),
    accent: TEAL,
  });
  return sendToMany(resolvedRecipients, payload);
}

export async function sendPayoutFailedEmail({ church = {}, payout = {}, recipients = null } = {}) {
  const resolvedRecipients = recipients || (await resolvePayoutRecipients(church));
  const displayAmount = payoutDisplayAmount(payout);
  const payload = buildBrandedInfoEmail({
    subject: "Payout to your account couldn't go through",
    headline: "Payout Needs Attention",
    intro: `${normalize(church.name) || "Your church"} has a Paystack payout that could not be completed.`,
    statusPill: "Payout failed",
    details: [
      ["Amount", formatAmount(displayAmount)],
      ["Reason", normalize(payout.failureReason || payout.failure_reason) || "Paystack did not provide a reason"],
      ["Bank", normalize(payout.bankName || payout.bank_name) || "—"],
      ["Account ending", normalize(payout.bankAccountLast4 || payout.bank_account_last4) || "—"],
      ["Reference", normalize(payout.paystackTransferCode || payout.paystack_transfer_code) || "—"],
    ],
    notes: ["Please check that the settlement bank details are correct and that the account is active."],
    actionLabel: "Check Paystack Settings",
    actionUrl: portalUrl("/admin/portal#admin/integrations"),
    accent: RED,
  });
  return sendToMany(resolvedRecipients, payload);
}

export async function sendSuperPayoutDigest({ summary = {}, anomalies = {}, recipients = null } = {}) {
  const targets = recipients || parseEmailList(process.env.PAYOUT_NOTIFICATION_SUPER_ADMIN_EMAIL || process.env.SUPER_ADMIN_EMAIL);
  if (!targets.length) return [];
  const today = new Date().toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg" });
  const overdue = Array.isArray(anomalies.overdue) ? anomalies.overdue.length : Number(anomalies.overdue || 0);
  const failed = Array.isArray(anomalies.failed) ? anomalies.failed.length : Number(anomalies.failed || 0);
  const drift = Array.isArray(anomalies.drift) ? anomalies.drift.length : Number(anomalies.drift || 0);
  const payload = buildBrandedInfoEmail({
    subject: `Churpay daily payout summary — ${today}`,
    headline: "Daily Payout Summary",
    intro: "Super admin payout visibility for today's settlements and exceptions.",
    statusPill: overdue || failed || drift ? "Review needed" : "All clear",
    details: [
      ["Settled today", `${summary.settledCount || 0} · ${formatAmount(summary.settledTotal || 0)}`],
      ["Pending", `${summary.pendingCount || 0} · ${formatAmount(summary.pendingTotal || 0)}`],
      ["Overdue", String(overdue)],
      ["Failed", String(failed)],
      ["Reconciliation drift", String(drift)],
    ],
    actionLabel: "Open Super Payouts",
    actionUrl: portalUrl("/super/portal#money/payouts"),
    accent: overdue || failed || drift ? RED : TEAL,
  });
  return sendToMany(targets, payload, false);
}
