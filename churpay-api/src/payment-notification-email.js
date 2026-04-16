/**
 * Payment notification email builders.
 *
 * Uses the existing buildBrandedInfoEmail() system from email-branding.js
 * so every email shares the same Syne 800 + Inter dark-card template with
 * the real Churpay logo.
 *
 * Feature flag: PAYMENT_NOTIFICATION_EMAILS_ENABLED=1
 */

import { buildBrandedInfoEmail, formatEmailDateTime, normalizeWebBaseUrl } from "./email-branding.js";
import { sendEmail } from "./email-delivery.js";

const TEAL = "#0ba896";
const RED = "#c0392b";
const NAVY = "#0f172a";

function normalize(value) {
  return String(value || "").trim();
}

function isEnabled() {
  const flag = normalize(process.env.PAYMENT_NOTIFICATION_EMAILS_ENABLED).toLowerCase();
  return ["1", "true", "yes", "on"].includes(flag);
}

function formatAmount(value) {
  const num = Math.round(Number(value) * 100) / 100;
  if (!Number.isFinite(num)) return "R 0.00";
  return `R ${num.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

// ─── Builders ────────────────────────────────────────────────────

export function buildPaymentSuccessEmail({
  recipientName = "",
  amount,
  fundName = "",
  churchName = "",
  provider = "",
  reference = "",
  createdAt,
  webBaseUrl,
}) {
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", normalize(fundName) || "General"],
    ["Church", normalize(churchName)],
    ["Method", normalize(provider) || "Online"],
    ["Date", formatEmailDateTime(createdAt) || "—"],
    ["Reference", normalize(reference) || "—"],
  ].filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Giving confirmed — ${formatAmount(amount)}`,
    recipientName,
    headline: "Thank You for Giving",
    intro: `Hi ${normalize(recipientName) || "there"}, your gift to ${normalize(churchName) || "your church"} has been received.`,
    statusPill: "Payment Confirmed",
    details,
    notes: [
      "This serves as your giving receipt. You can view your full giving history in the Churpay app.",
    ],
    actionLabel: "View Giving History",
    actionUrl: `${normalizeWebBaseUrl(webBaseUrl)}/give`,
    accent: TEAL,
    webBaseUrl,
  });
}

export function buildPaymentFailedEmail({
  recipientName = "",
  amount,
  fundName = "",
  churchName = "",
  provider = "",
  reason = "",
  createdAt,
  webBaseUrl,
}) {
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", normalize(fundName) || "General"],
    ["Church", normalize(churchName)],
    ["Method", normalize(provider) || "Online"],
    ["Date", formatEmailDateTime(createdAt) || "—"],
    ["Reason", normalize(reason) || "Payment could not be completed"],
  ].filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Payment not completed — ${formatAmount(amount)}`,
    recipientName,
    headline: "Payment Not Completed",
    intro: `Hi ${normalize(recipientName) || "there"}, your payment to ${normalize(churchName) || "your church"} could not be processed.`,
    statusPill: "Payment Failed",
    details,
    notes: [
      "No money was deducted from your account. You can try again from the Churpay app.",
    ],
    actionLabel: "Try Again",
    actionUrl: `${normalizeWebBaseUrl(webBaseUrl)}/give`,
    accent: RED,
    webBaseUrl,
  });
}

export function buildRecurringPaymentEmail({
  recipientName = "",
  amount,
  fundName = "",
  churchName = "",
  frequency = "Monthly",
  nextBillingDate = "",
  reference = "",
  webBaseUrl,
}) {
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", normalize(fundName) || "General"],
    ["Church", normalize(churchName)],
    ["Frequency", normalize(frequency) || "Monthly"],
    normalize(nextBillingDate) ? ["Next billing", normalize(nextBillingDate)] : null,
    ["Reference", normalize(reference) || "—"],
  ].filter(Boolean).filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Recurring gift received — ${formatAmount(amount)}`,
    recipientName,
    headline: "Monthly Gift Received",
    intro: `Hi ${normalize(recipientName) || "there"}, your recurring gift has been processed.`,
    statusPill: "Recurring",
    details,
    notes: [
      "Your recurring giving is active. To change or cancel, visit Settings in the Churpay app.",
    ],
    actionLabel: "Manage Recurring",
    actionUrl: `${normalizeWebBaseUrl(webBaseUrl)}/give`,
    accent: TEAL,
    webBaseUrl,
  });
}

export function buildCashReceiptEmail({
  recipientName = "",
  amount,
  fundName = "",
  churchName = "",
  recordedBy = "",
  reference = "",
  createdAt,
  webBaseUrl,
}) {
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", normalize(fundName) || "General"],
    ["Church", normalize(churchName)],
    normalize(recordedBy) ? ["Recorded by", normalize(recordedBy)] : null,
    ["Date", formatEmailDateTime(createdAt) || "—"],
    ["Reference", normalize(reference) || "—"],
  ].filter(Boolean).filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Cash giving recorded — ${formatAmount(amount)}`,
    recipientName,
    headline: "Cash Gift Recorded",
    intro: `Hi ${normalize(recipientName) || "there"}, your church has recorded a cash gift on your behalf.`,
    statusPill: "Cash Recorded",
    details,
    notes: [
      "This receipt confirms your cash giving was recorded. No online payment was processed.",
    ],
    actionLabel: "View Giving History",
    actionUrl: `${normalizeWebBaseUrl(webBaseUrl)}/give`,
    accent: NAVY,
    webBaseUrl,
  });
}

// ─── Sender helpers ──────────────────────────────────────────────

/**
 * Look up a member's email by ID, build the email, and send it.
 * Returns null silently if disabled, no email found, or on error.
 */
export async function sendPaymentSuccessNotification(db, {
  memberId,
  memberEmail,
  memberName,
  amount,
  fundName,
  churchName,
  provider,
  reference,
  createdAt,
}) {
  if (!isEnabled()) return null;
  const email = normalize(memberEmail) || await lookupMemberEmail(db, memberId);
  if (!email) return null;
  try {
    const payload = buildPaymentSuccessEmail({
      recipientName: normalize(memberName),
      amount,
      fundName,
      churchName,
      provider,
      reference,
      createdAt,
    });
    return { to: email, ...payload };
  } catch (err) {
    console.error("[payment-notification] success email build failed", err?.message || err);
    return null;
  }
}

export async function sendPaymentFailedNotification(db, {
  memberId,
  memberEmail,
  memberName,
  amount,
  fundName,
  churchName,
  provider,
  reason,
  createdAt,
}) {
  if (!isEnabled()) return null;
  const email = normalize(memberEmail) || await lookupMemberEmail(db, memberId);
  if (!email) return null;
  try {
    const payload = buildPaymentFailedEmail({
      recipientName: normalize(memberName),
      amount,
      fundName,
      churchName,
      provider,
      reason,
      createdAt,
    });
    return { to: email, ...payload };
  } catch (err) {
    console.error("[payment-notification] failed email build failed", err?.message || err);
    return null;
  }
}

export async function sendCashReceiptNotification(db, {
  memberId,
  memberEmail,
  memberName,
  amount,
  fundName,
  churchName,
  recordedBy,
  reference,
  createdAt,
}) {
  if (!isEnabled()) return null;
  const email = normalize(memberEmail) || await lookupMemberEmail(db, memberId);
  if (!email) return null;
  try {
    const payload = buildCashReceiptEmail({
      recipientName: normalize(memberName),
      amount,
      fundName,
      churchName,
      recordedBy,
      reference,
      createdAt,
    });
    await sendEmail({ to: email, ...payload });
    return { ok: true };
  } catch (err) {
    console.error("[payment-notification] cash receipt email failed", err?.message || err);
    return null;
  }
}

// ─── Internal ────────────────────────────────────────────────────

async function lookupMemberEmail(db, memberId) {
  if (!memberId) return "";
  try {
    const row = await db.oneOrNone("SELECT email FROM members WHERE id = $1", [memberId]);
    return normalize(row?.email);
  } catch (err) {
    console.error("[payment-notification] member email lookup failed", err?.message || err);
    return "";
  }
}
