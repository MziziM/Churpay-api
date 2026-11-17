/**
 * PDF receipt & invoice download routes.
 *
 * GET /api/transactions/:id/receipt       — member downloads their giving receipt
 * GET /api/subscriptions/:id/invoice      — member downloads subscription invoice
 * GET /api/receipts/download?token=JWT    — tokenised link for email CTAs (no auth needed)
 */

import express from "express";
import crypto from "node:crypto";
import { db } from "./db.js";
import { requireAuth } from "./auth.js";
import {
  generateGivingReceipt,
  generateSubscriptionInvoice,
  generateCashReceipt,
  generateFailedPaymentRecord,
} from "./invoice-pdf.js";
import { loadLogoBuffer } from "./print-doc-pdf.js";
import { buildPaymentSuccessEmail, buildPaymentFailedEmail, buildCashReceiptEmail } from "./payment-notification-email.js";
import { buildGrowthSubscriptionConfirmationEmail } from "./subscription-email.js";

const router = express.Router();

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const CHURCH_EVENT_TICKET_SOURCE = "EVENT_TICKET";
const PI_NOTE_TYPE_TEXT_SQL =
  "nullif((regexp_match(coalesce(pi.notes, ''), '\"type\"\\s*:\\s*\"([A-Za-z_]+)\"'))[1], '')";
const PI_SOURCE_TEXT_SQL = `coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), ${PI_NOTE_TYPE_TEXT_SQL}, 'DIRECT_APP')`;
const RECEIPT_FUND_NAME_DISPLAY_SQL = `case when upper(${PI_SOURCE_TEXT_SQL}) = '${CHURCH_EVENT_TICKET_SOURCE}' then 'Event ticket' else f.name end`;

function normalize(value) {
  return String(value || "").trim();
}

function toCurrencyNumber(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

// ─── Simple HMAC token for email links ───────────────────────────
// Not a full JWT — just a lightweight signed token so email CTAs
// don't require the member to log in.

const TOKEN_SECRET = normalize(process.env.RECEIPT_TOKEN_SECRET) || normalize(process.env.JWT_SECRET) || "churpay-receipt-default-secret";
const TOKEN_MAX_AGE_MS = 30 * 24 * 60 * 60 * 1000; // 30 days

export function createReceiptToken(transactionId, memberId) {
  const payload = `${transactionId}:${memberId}:${Date.now()}`;
  const hmac = crypto.createHmac("sha256", TOKEN_SECRET).update(payload).digest("hex");
  const token = Buffer.from(`${payload}:${hmac}`).toString("base64url");
  return token;
}

function verifyReceiptToken(token) {
  try {
    const decoded = Buffer.from(token, "base64url").toString("utf8");
    const parts = decoded.split(":");
    if (parts.length < 4) return null;

    const hmac = parts.pop();
    const timestamp = parseInt(parts.pop(), 10);
    const memberId = parts.pop();
    const transactionId = parts.join(":");

    // Check expiry
    if (Date.now() - timestamp > TOKEN_MAX_AGE_MS) return null;

    // Verify HMAC
    const payload = `${transactionId}:${memberId}:${timestamp}`;
    const expected = crypto.createHmac("sha256", TOKEN_SECRET).update(payload).digest("hex");
    if (!crypto.timingSafeEqual(Buffer.from(hmac, "hex"), Buffer.from(expected, "hex"))) return null;

    return { transactionId, memberId };
  } catch {
    return null;
  }
}

function canDownloadAnyReceipt(user) {
  const role = normalize(user?.role).toLowerCase();
  return user?.isStaff || user?.isAdmin || ["admin", "accountant", "finance", "super"].includes(role);
}

// Finance staff may download receipts for their OWN church only (church data walls check, 2026-11-03: any church's
// staff could download any church's receipts).
function canDownloadChurchReceipt(user, churchId) {
  const own = normalize(user?.church_id || user?.churchId);
  return canDownloadAnyReceipt(user) && Boolean(own) && own === normalize(churchId);
}

// ─── Transaction query ───────────────────────────────────────────

async function fetchTransactionForReceipt(transactionId) {
  return db.oneOrNone(
    `
    SELECT
      t.id,
      t.church_id as "churchId",
      t.reference,
      t.amount,
      t.amount_gross as "amountGross",
      t.platform_fee_amount as "platformFee",
      t.payfast_fee_amount as "processingFee",
      t.church_net_amount as "churchNetAmount",
      t.channel,
      t.provider,
      t.payer_name as "payerName",
      t.payer_email as "payerEmail",
      coalesce(pi.payer_type, t.payer_type) as "payerType",
      t.created_at as "createdAt",
      ${RECEIPT_FUND_NAME_DISPLAY_SQL} as "fundName",
      c.name as "churchName", c.logo_url as "churchLogoUrl",
      pi.status as "intentStatus",
      ${PI_SOURCE_TEXT_SQL} as source,
      pi.member_phone as "memberPhone",
      pi.member_name as "memberName",
      pi.on_behalf_of_member_id as "onBehalfOfMemberId",
      pi.recurring_giving_id as "recurringGivingId"
    FROM transactions t
    LEFT JOIN funds f ON f.id = t.fund_id
    LEFT JOIN churches c ON c.id = t.church_id
    LEFT JOIN payment_intents pi ON pi.id = t.payment_intent_id
    WHERE t.id = $1
    `,
    [transactionId]
  );
}

async function fetchPaymentIntentForReceipt(intentId) {
  return db.oneOrNone(
    `
    SELECT
      pi.id,
      pi.status,
      pi.amount,
      ${PI_SOURCE_TEXT_SQL} as source,
      pi.provider,
      pi.m_payment_id as reference,
      pi.member_name as "memberName",
      pi.member_phone as "memberPhone",
      pi.payer_name as "payerName",
      pi.payer_email as "payerEmail",
      pi.payer_type as "payerType",
      pi.created_at as "createdAt",
      pi.recurring_giving_id as "recurringGivingId",
      pi.cash_verified_by as "cashVerifiedBy",
      ${RECEIPT_FUND_NAME_DISPLAY_SQL} as "fundName",
      c.name as "churchName", c.logo_url as "churchLogoUrl"
    FROM payment_intents pi
    LEFT JOIN funds f ON f.id = pi.fund_id
    LEFT JOIN churches c ON c.id = pi.church_id
    WHERE pi.id = $1
    `,
    [intentId]
  );
}

async function fetchRecurringGiving(recurringId) {
  if (!recurringId) return null;
  return db.oneOrNone(
    `
    SELECT
      id,
      donation_amount as amount,
      gross_amount as "grossAmount",
      platform_fee_amount as "platformFeeAmount",
      frequency,
      status,
      next_billing_date as "nextBillingDate",
      payfast_token as "payfastToken",
      cycles_completed as "cyclesCompleted"
    FROM recurring_givings
    WHERE id = $1
    `,
    [recurringId]
  );
}

// ─── Routes ──────────────────────────────────────────────────────

/**
 * Download receipt for a transaction (authenticated member).
 */
router.get("/transactions/:id/receipt", requireAuth, async (req, res) => {
  try {
    const { id } = req.params;
    if (!id || !UUID_REGEX.test(id)) {
      return res.status(400).json({ error: "Valid transaction ID is required" });
    }

    const tx = await fetchTransactionForReceipt(id);
    if (!tx) return res.status(404).json({ error: "Transaction not found" });

    // Auth: member must own the transaction (match by phone or member_id)
    const userPhone = normalize(req.user?.phone);
    const userEmail = normalize(req.user?.email);
    const txPhone = normalize(tx.memberPhone);
    const txEmail = normalize(tx.payerEmail);
    const isMemberMatch = (userPhone && userPhone === txPhone) || (userEmail && userEmail === txEmail);

    if (!isMemberMatch && !canDownloadChurchReceipt(req.user, tx.churchId)) {
      return res.status(403).json({ error: "Not authorized to download this receipt" });
    }

    const pdfBuffer = await buildReceiptPdf(tx);

    const filename = `churpay-receipt-${normalize(tx.reference) || id}.pdf`;
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `attachment; filename="${filename}"`);
    res.setHeader("Content-Length", pdfBuffer.length);
    res.send(pdfBuffer);
  } catch (err) {
    console.error("[receipts] download error", err?.message || err);
    res.status(500).json({ error: "Could not generate receipt" });
  }
});

/**
 * Download subscription invoice (authenticated member).
 */
router.get("/subscriptions/:id/invoice", requireAuth, async (req, res) => {
  try {
    const { id } = req.params;
    if (!id || !UUID_REGEX.test(id)) {
      return res.status(400).json({ error: "Valid recurring giving ID is required" });
    }

    const recurring = await fetchRecurringGiving(id);
    if (!recurring) return res.status(404).json({ error: "Subscription not found" });

    // Get latest transaction for this subscription
    const tx = await db.oneOrNone(
      `
      SELECT
        t.id, t.church_id as "churchId", t.reference, t.amount, t.amount_gross as "amountGross",
        t.platform_fee_amount as "platformFee", t.payfast_fee_amount as "processingFee",
        t.church_net_amount as "churchNetAmount", t.provider, t.payer_name as "payerName",
        t.created_at as "createdAt",
        f.name as "fundName", c.name as "churchName", c.logo_url as "churchLogoUrl",
        pi.member_name as "memberName", pi.member_phone as "memberPhone"
      FROM transactions t
      LEFT JOIN funds f ON f.id = t.fund_id
      LEFT JOIN churches c ON c.id = t.church_id
      LEFT JOIN payment_intents pi ON pi.id = t.payment_intent_id
      WHERE pi.recurring_giving_id = $1
      ORDER BY t.created_at DESC
      LIMIT 1
      `,
      [id]
    );

    if (!tx) return res.status(404).json({ error: "No transactions found for this subscription" });

    // Auth check: the giver (a real phone match, never two blanks) or the church's own finance staff
    const userPhone = normalize(req.user?.phone);
    const txPhone = normalize(tx.memberPhone);
    if (!(userPhone && userPhone === txPhone) && !canDownloadChurchReceipt(req.user, tx.churchId)) {
      return res.status(403).json({ error: "Not authorized" });
    }

    const nextBilling = recurring.nextBillingDate
      ? new Intl.DateTimeFormat("en-ZA", { dateStyle: "medium", timeZone: "Africa/Johannesburg" }).format(new Date(recurring.nextBillingDate))
      : "";

    const pdfBuffer = await generateSubscriptionInvoice({
      memberName: normalize(tx.memberName || tx.payerName),
      churchName: normalize(tx.churchName),
      fundName: normalize(tx.fundName),
      amount: toCurrencyNumber(tx.amount || tx.amountGross),
      frequency: normalize(recurring.frequency) || "Monthly",
      nextBillingDate: nextBilling,
      reference: normalize(tx.reference),
      processingFee: toCurrencyNumber(tx.processingFee),
      platformFee: toCurrencyNumber(tx.platformFee),
      churchNetAmount: toCurrencyNumber(tx.churchNetAmount),
    });

    const filename = `churpay-invoice-${normalize(tx.reference) || id}.pdf`;
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `attachment; filename="${filename}"`);
    res.setHeader("Content-Length", pdfBuffer.length);
    res.send(pdfBuffer);
  } catch (err) {
    console.error("[receipts] subscription invoice error", err?.message || err);
    res.status(500).json({ error: "Could not generate invoice" });
  }
});

/**
 * Tokenised download — no auth required. Used in email CTAs.
 */
router.get("/receipts/download", async (req, res) => {
  try {
    const token = normalize(req.query.token);
    if (!token) return res.status(400).json({ error: "Token is required" });

    const verified = verifyReceiptToken(token);
    if (!verified) return res.status(401).json({ error: "Invalid or expired token" });

    const tx = await fetchTransactionForReceipt(verified.transactionId);
    if (!tx) return res.status(404).json({ error: "Transaction not found" });

    const pdfBuffer = await buildReceiptPdf(tx);

    const filename = `churpay-receipt-${normalize(tx.reference) || verified.transactionId}.pdf`;
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `attachment; filename="${filename}"`);
    res.setHeader("Content-Length", pdfBuffer.length);
    res.send(pdfBuffer);
  } catch (err) {
    console.error("[receipts] token download error", err?.message || err);
    res.status(500).json({ error: "Could not generate receipt" });
  }
});

// ─── PDF builder dispatch ────────────────────────────────────────

async function buildReceiptPdf(tx) {
  // the church's own logo heads its receipts (founder 2026-11-18); a receipt never fails on it
  const churchLogo = await loadLogoBuffer(tx.churchLogoUrl).catch(() => null);
  const isAnonymous = ["anonymous", "unattributed"].includes(normalize(tx.payerType).toLowerCase());
  const memberName = isAnonymous ? normalize(tx.payerName) || "Anonymous donor" : normalize(tx.memberName || tx.payerName);
  const isCash = normalize(tx.provider) === "cash" || normalize(tx.source) === "CASH";
  const isFailed = ["FAILED", "CANCELLED"].includes(normalize(tx.intentStatus));
  const isRecurring = !!tx.recurringGivingId;

  if (isCash) {
    return generateCashReceipt({
      churchLogo,
      memberName,
      churchName: normalize(tx.churchName),
      fundName: normalize(tx.fundName),
      amount: toCurrencyNumber(tx.amount || tx.amountGross),
      reference: normalize(tx.reference),
      createdAt: tx.createdAt,
    });
  }

  if (isFailed) {
    return generateFailedPaymentRecord({
      memberName,
      churchName: normalize(tx.churchName),
      fundName: normalize(tx.fundName),
      amount: toCurrencyNumber(tx.amount || tx.amountGross),
      provider: normalize(tx.provider),
      reference: normalize(tx.reference),
      createdAt: tx.createdAt,
    });
  }

  if (isRecurring) {
    const recurring = await fetchRecurringGiving(tx.recurringGivingId);
    const nextBilling = recurring?.nextBillingDate
      ? new Intl.DateTimeFormat("en-ZA", { dateStyle: "medium", timeZone: "Africa/Johannesburg" }).format(new Date(recurring.nextBillingDate))
      : "";

    return generateSubscriptionInvoice({
      memberName,
      churchName: normalize(tx.churchName),
      fundName: normalize(tx.fundName),
      amount: toCurrencyNumber(tx.amount || tx.amountGross),
      frequency: normalize(recurring?.frequency) || "Monthly",
      nextBillingDate: nextBilling,
      reference: normalize(tx.reference),
      processingFee: toCurrencyNumber(tx.processingFee),
      platformFee: toCurrencyNumber(tx.platformFee),
      churchNetAmount: toCurrencyNumber(tx.churchNetAmount),
    });
  }

  // Default: one-time giving receipt
  return generateGivingReceipt({
      churchLogo,
    memberName,
    churchName: normalize(tx.churchName),
    fundName: normalize(tx.fundName),
    amount: toCurrencyNumber(tx.amount || tx.amountGross),
    provider: normalize(tx.provider),
    reference: normalize(tx.reference),
    createdAt: tx.createdAt,
  });
}

// Development preview routes: off in production, where anyone could make the server build PDFs (security scan, founder
// 2026-11-03: 'yes fix all')
router.use(["/invoice-preview", "/email-template-preview"], (_req, res, next) => {
  if (process.env.NODE_ENV === "production") return res.status(404).json({ error: "Not found" });
  return next();
});
router.get("/invoice-preview", async (req, res) => {
  try {
    const pdfBuffer = await generateSubscriptionInvoice({
      memberName: "John Doe",
      churchName: "Great Commission Church",
      fundName: "General Fund",
      amount: 100.00,
      frequency: "Monthly",
      billingPeriod: "April 2026",
      nextBillingDate: "2026-05-01",
      reference: "REC-12345",
      invoiceNumber: "INV-2026-001",
      processingFee: 2.50,
      platformFee: 0.75,
      churchNetAmount: 96.75,
    });

    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", 'inline; filename="invoice-preview.pdf"');
    return res.send(pdfBuffer);
  } catch (err) {
    console.error("[invoice-preview] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to generate invoice preview" });
  }
});

router.get("/email-template-preview", async (req, res) => {
  try {
    const templateType = req.query.type || "payment-success";
    let emailHtml = "";

    switch (templateType) {
      case "payment-success":
        emailHtml = buildPaymentSuccessEmail({
          memberName: "John Doe",
          churchName: "Great Commission Church",
          amount: 100.00,
          fundName: "General Fund",
          reference: "REC-12345",
          date: new Date().toISOString(),
          webBaseUrl: "https://churpay.com",
        }).html;
        break;
      case "payment-failed":
        emailHtml = buildPaymentFailedEmail({
          memberName: "John Doe",
          churchName: "Great Commission Church",
          amount: 100.00,
          fundName: "General Fund",
          reference: "REC-12345",
          date: new Date().toISOString(),
          webBaseUrl: "https://churpay.com",
        }).html;
        break;
      case "cash-receipt":
        emailHtml = buildCashReceiptEmail({
          memberName: "John Doe",
          churchName: "Great Commission Church",
          amount: 100.00,
          fundName: "General Fund",
          reference: "CASH-12345",
          date: new Date().toISOString(),
          webBaseUrl: "https://churpay.com",
        }).html;
        break;
      case "subscription":
        emailHtml = buildGrowthSubscriptionConfirmationEmail({
          memberName: "John Doe",
          churchName: "Great Commission Church",
          fundName: "General Fund",
          amount: 100.00,
          frequency: "Monthly",
          nextBillingDate: "2026-05-01",
          webBaseUrl: "https://churpay.com",
        }).html;
        break;
      default:
        return res.status(400).json({ error: "Invalid template type. Use: payment-success, payment-failed, cash-receipt, or subscription" });
    }

    return res.send(emailHtml);
  } catch (err) {
    console.error("[email-template-preview] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to generate email template preview" });
  }
});

export default router;
