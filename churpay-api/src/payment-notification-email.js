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
const INK = "#111111";

function normalize(value) {
  return String(value || "").trim();
}

function isEnabled() {
  const flag = normalize(process.env.PAYMENT_NOTIFICATION_EMAILS_ENABLED).toLowerCase();
  if (["0", "false", "no", "off"].includes(flag)) return false;
  return true;
}

function isSuperAdminCopyEnabled() {
  const flag = normalize(process.env.PAYMENT_NOTIFICATION_SUPER_ADMIN_ENABLED).toLowerCase();
  if (["0", "false", "no", "off"].includes(flag)) return false;
  return true;
}

function parseEmailList(value) {
  const seen = new Set();
  return String(value || "")
    .split(/[,\s;]+/g)
    .map((item) => normalize(item).toLowerCase())
    .filter((item) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(item))
    .filter((item) => {
      if (seen.has(item)) return false;
      seen.add(item);
      return true;
    });
}

function superAdminNotificationEmails() {
  return parseEmailList(
    [
      process.env.PAYMENT_NOTIFICATION_SUPER_ADMIN_EMAILS,
      process.env.CHURPAY_PAYMENT_NOTIFICATION_EMAILS,
      process.env.SUPER_ADMIN_EMAIL,
      "super@churpay.com",
    ]
      .filter(Boolean)
      .join(",")
  );
}

function formatAmount(value) {
  const num = Math.round(Number(value) * 100) / 100;
  if (!Number.isFinite(num)) return "R 0.00";
  return `R ${num.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

function formatReferenceWithFund(reference, fundName) {
  const ref = normalize(reference);
  const fund = normalize(fundName) || "General";
  if (!ref) return fund;
  return `${ref} · ${fund}`;
}

// ─── Builders ────────────────────────────────────────────────────

export function buildPaymentSuccessEmail({
  recipientName = "",
  amount,
  fundName = "",
  churchName = "",
  provider = "",
  reference = "",
  payerName = "",
  payerEmail = "",
  createdAt,
  webBaseUrl,
}) {
  const resolvedFundName = normalize(fundName) || "General";
  const amountLabel = formatAmount(amount);
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", resolvedFundName],
    ["Church", normalize(churchName)],
    normalize(payerName) ? ["Giver", normalize(payerName)] : null,
    normalize(payerEmail) ? ["Giver email", normalize(payerEmail)] : null,
    ["Method", normalize(provider) || "Online"],
    ["Date", formatEmailDateTime(createdAt) || "—"],
    ["Reference", formatReferenceWithFund(reference, resolvedFundName)],
  ].filter(Boolean).filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Giving confirmed — ${resolvedFundName} — ${amountLabel}`,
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
  const resolvedFundName = normalize(fundName) || "General";
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", resolvedFundName],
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
  const resolvedFundName = normalize(fundName) || "General";
  const amountLabel = formatAmount(amount);
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", resolvedFundName],
    ["Church", normalize(churchName)],
    ["Frequency", normalize(frequency) || "Monthly"],
    normalize(nextBillingDate) ? ["Next billing", normalize(nextBillingDate)] : null,
    ["Reference", formatReferenceWithFund(reference, resolvedFundName)],
  ].filter(Boolean).filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Recurring gift received — ${resolvedFundName} — ${amountLabel}`,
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
  const resolvedFundName = normalize(fundName) || "General";
  const amountLabel = formatAmount(amount);
  const details = [
    ["Amount", formatAmount(amount)],
    ["Fund", resolvedFundName],
    ["Church", normalize(churchName)],
    normalize(recordedBy) ? ["Recorded by", normalize(recordedBy)] : null,
    ["Date", formatEmailDateTime(createdAt) || "—"],
    ["Reference", formatReferenceWithFund(reference, resolvedFundName)],
  ].filter(Boolean).filter(([, v]) => v && v !== "—");

  return buildBrandedInfoEmail({
    subject: `Cash giving recorded — ${resolvedFundName} — ${amountLabel}`,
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
    accent: INK,
    webBaseUrl,
  });
}

// ─── Sender helpers ──────────────────────────────────────────────

/**
 * Look up a member's email by ID, build the email, and send it.
 * Returns null silently if disabled, no email found, or on error.
 */
// The church is emailed for every gift (founder 2026-11-21: "why emails dont go to the church when someone gave" ...
// "notify churches per gift vial email" ... "even if anonymous"). An anonymous gift is emailed too, and the giver is
// named "Anonymous": the email never carries the name or address of someone who asked not to be named.
export function buildChurchGiftEmail({ churchName = "", amount, fundName = "", payerName = "", anonymous = false, provider = "", reference = "", createdAt, webBaseUrl }) {
  const fund = normalize(fundName) || "General";
  const amountLabel = formatAmount(amount);
  const giver = anonymous ? "Anonymous" : normalize(payerName) || "Someone";
  const details = [
    ["Amount", amountLabel],
    ["Fund", fund],
    ["Giver", giver],
    ["Method", normalize(provider) || "Online"],
    ["Date", formatEmailDateTime(createdAt) || ""],
    ["Reference", normalize(reference)],
  ].filter(([, v]) => v);
  return buildBrandedInfoEmail({
    subject: `New gift — ${fund} — ${amountLabel}`,
    recipientName: normalize(churchName),
    headline: "A gift came in",
    intro: anonymous ? `An anonymous gift of ${amountLabel} came in for ${fund}.` : `${giver} gave ${amountLabel} to ${fund}.`,
    statusPill: "Gift received",
    details,
    notes: ["It is in your admin portal under Finance, Transactions, and is paid out to the church's bank account with your next payout."],
    actionLabel: "Open the portal",
    actionUrl: `${String(process.env.PUBLIC_BASE_URL || process.env.API_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/`,
    accent: TEAL,
    webBaseUrl,
  });
}

/** Who at the church is emailed: its own logins (admin@thechurch…) that are switched on; a church with none, its admins. */
export async function churchGiftEmailRecipients(db, churchId) {
  const rows = await db.manyOrNone(
    `select lower(m.email) as email, coalesce(m.account_type, 'PERSONAL') as kind
       from members m
      where m.church_id = $1 and m.deleted_at is null and coalesce(m.email, '') <> ''
        and ((m.account_type = 'OFFICE' and to_jsonb(m)->>'login_disabled_at' is null)
          or (coalesce(m.account_type, 'PERSONAL') = 'PERSONAL' and lower(coalesce(m.role, 'member')) in ('admin', 'owner')))`,
    [churchId]
  );
  const office = rows.filter((r) => r.kind === "OFFICE").map((r) => r.email);
  return parseEmailList((office.length ? office : rows.map((r) => r.email)).join(","));
}

/** The emails to queue for one gift: one per church address, never to the giver's own address. */
export async function buildChurchGiftNotifications(db, { churchId, giverEmail = "", ...gift }) {
  if (!isEnabled() || !churchId) return [];
  const giver = normalize(giverEmail).toLowerCase();
  const to = (await churchGiftEmailRecipients(db, churchId)).filter((email) => email !== giver);
  if (!to.length) return [];
  const payload = buildChurchGiftEmail(gift);
  return to.map((email) => ({ to: email, ...payload }));
}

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

export function buildSuperAdminPaymentSuccessNotifications({
  giverEmail = "",
  memberName = "",
  memberEmail = "",
  amount,
  fundName,
  churchName,
  provider,
  reference,
  createdAt,
}) {
  if (!isEnabled() || !isSuperAdminCopyEnabled()) return [];
  const giver = normalize(giverEmail || memberEmail).toLowerCase();
  return superAdminNotificationEmails()
    .filter((email) => email && email !== giver)
    .map((email) => {
      const payload = buildPaymentSuccessEmail({
        recipientName: "Churpay team",
        amount,
        fundName,
        churchName,
        provider,
        reference,
        payerName: memberName,
        payerEmail: memberEmail || giverEmail,
        createdAt,
      });
      return {
        to: email,
        ...payload,
        subject: `Churpay copy — ${payload.subject}`,
      };
    });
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
    if (isSuperAdminCopyEnabled()) {
      const copyRecipients = superAdminNotificationEmails().filter((recipient) => recipient !== email);
      for (const recipient of copyRecipients) {
        await sendEmail({
          to: recipient,
          ...payload,
          subject: `Churpay copy — ${payload.subject}`,
        });
      }
    }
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
