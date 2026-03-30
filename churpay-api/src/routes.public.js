import express from "express";
import { db } from "./db.js";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import { ensureUniqueJoinCode, joinCodePrefixFromChurchName, normalizeJoinCode } from "./join-code.js";
import { sendEmail } from "./email-delivery.js";
import { createNotification } from "./notifications.js";
import {
  createVerificationChallenge,
  verificationCodeMatches,
  verificationExpired,
  verificationTokenMatches,
} from "./email-verification.js";
import { encryptSecret, hasSecretEncryptionKey, maskSecret } from "./secrets-crypto.js";
import { upsertChurchDonor } from "./church-donors.js";
import { PaymentGatewayFactory } from "./payments/index.js";
import {
  buildBookDemoAdminEmail,
  buildBookDemoCustomerEmail,
  resolveBookDemoDetails,
} from "./book-demo-email.js";
import { buildBrandedCodeEmail, buildBrandedInfoEmail } from "./email-branding.js";

const router = express.Router();

const DEFAULT_PLATFORM_FEE_FIXED = 2.5;
const DEFAULT_PLATFORM_FEE_PCT = 0.0075;
const DEFAULT_SUPERADMIN_CUT_PCT = 1.0;
const DEFAULT_CASH_RECORD_FEE_ENABLED = false;
const DEFAULT_CASH_RECORD_FEE_RATE = 0.0075;
// Onboarding documents are base64-encoded in JSON, so payload size is larger than raw files.
// Keep per-document size capped, but allow enough JSON headroom for two documents + metadata.
const MAX_ONBOARDING_DOC_BYTES = 10 * 1024 * 1024;
const MAX_JOB_CV_BYTES = 8 * 1024 * 1024;
const ONBOARDING_JSON_LIMIT = String(process.env.ONBOARDING_JSON_LIMIT || "50mb");
const onboardingJsonParser = express.json({ limit: ONBOARDING_JSON_LIMIT });
const DEFAULT_BOOK_DEMO_NOTIFY_EMAIL = "super@churpay.com";
const BOOK_DEMO_ACTIVE_STATUSES = new Set(["BOOKED", "CONFIRMED"]);
const ONBOARDING_SUBSCRIPTION_PLAN_CODES = new Set(["GROWTH_MONTHLY", "GROWTH_ANNUAL"]);
const BOOK_DEMO_TIME_SLOTS = Object.freeze([
  "08:00",
  "08:30",
  "09:00",
  "09:30",
  "10:00",
  "10:30",
  "11:00",
  "11:30",
  "12:00",
  "12:30",
  "13:00",
  "13:30",
  "14:00",
  "14:30",
  "15:00",
  "15:30",
  "16:00",
  "16:30",
  "17:00",
  "17:30",
]);
const ONBOARDING_EMAIL_VERIFICATION_COLUMNS = [
  "admin_email_verified",
  "admin_email_verified_at",
  "admin_email_verification_token_hash",
  "admin_email_verification_code_hash",
  "admin_email_verification_expires_at",
  "admin_email_verification_sent_at",
  "admin_email_verification_attempts",
];
const PUBLIC_JOB_EMPLOYMENT_TYPES = new Set(["FULL_TIME", "PART_TIME", "CONTRACT", "INTERNSHIP", "VOLUNTEER"]);
const allowedOnboardingMimeTypes = new Set([
  "application/pdf",
  "image/jpeg",
  "image/png",
  "image/webp",
]);
const allowedJobCvMimeTypes = new Set([
  "application/pdf",
  "application/msword",
  "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
]);
let onboardingColumnsPromise = null;

function normalize(value) {
  return String(value || "").trim();
}

function isUuid(value) {
  const v = normalize(value);
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(v);
}

function validateEmail(value) {
  const v = normalize(value).toLowerCase();
  if (!v) return "";
  const ok = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(v);
  return ok ? v : "";
}

function normalizePhone(value) {
  const phone = normalize(value).replace(/\s+/g, "");
  if (!phone) return "";
  const ok = /^[+\d][\d-]{6,20}$/.test(phone);
  return ok ? phone : "";
}

function normalizeIsoDate(value) {
  const date = normalize(value);
  return /^\d{4}-\d{2}-\d{2}$/.test(date) ? date : "";
}

function normalizeIsoTime(value) {
  const raw = normalize(value);
  const match = raw.match(/^([01]\d|2[0-3]):([0-5]\d)(?::[0-5]\d)?$/);
  if (!match) return "";
  return `${match[1]}:${match[2]}`;
}

function normalizeBookDemoStatus(value) {
  const status = normalize(value).toUpperCase();
  if (!status) return "BOOKED";
  return ["BOOKED", "CONFIRMED", "CANCELED"].includes(status) ? status : "BOOKED";
}

function normalizeOnboardingSubscriptionPlanCode(value) {
  const key = normalize(value).toUpperCase();
  if (key === "ANNUAL" || key === "YEARLY" || key === "GROWTH_ANNUAL") return "GROWTH_ANNUAL";
  return "GROWTH_MONTHLY";
}

function onboardingSubscriptionPlanLabel(planCode) {
  return normalizeOnboardingSubscriptionPlanCode(planCode) === "GROWTH_ANNUAL"
    ? "Growth Annual (R4,990/year)"
    : "Growth Monthly (R499/month)";
}

function resolveBookDemoRecipients() {
  const recipients = new Set();
  const envRecipient = validateEmail(process.env.BOOK_DEMO_NOTIFY_EMAIL);
  const superRecipient = validateEmail(process.env.SUPER_ADMIN_EMAIL);
  const fallback = validateEmail(DEFAULT_BOOK_DEMO_NOTIFY_EMAIL);
  if (envRecipient) recipients.add(envRecipient);
  if (superRecipient) recipients.add(superRecipient);
  if (fallback) recipients.add(fallback);
  return [...recipients];
}

function normalizeAccountNumber(value) {
  const raw = normalize(value).replace(/\s+/g, "");
  const digits = raw.replace(/[^0-9]/g, "");
  if (!digits) return "";
  if (digits.length < 6 || digits.length > 20) return "";
  return digits;
}

function normalizeBranchCode(value) {
  const raw = normalize(value).replace(/\s+/g, "");
  const digits = raw.replace(/[^0-9]/g, "");
  if (!digits) return "";
  if (digits.length < 4 || digits.length > 10) return "";
  return digits;
}

function sanitizeFilename(value) {
  return normalize(value).replace(/[^\w.\-()\s]/g, "").slice(0, 120);
}

function sha256Hex(value) {
  return crypto.createHash("sha256").update(String(value || ""), "utf8").digest("hex");
}

function toCurrencyNumber(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function parseAmount(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return null;
  return toCurrencyNumber(n);
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function parseUploadedDocument(raw, fallbackName) {
  if (!raw) return null;

  let mime = "";
  let filename = fallbackName;
  let base64 = "";

  if (typeof raw === "string") {
    const dataUri = raw.trim();
    const match = dataUri.match(/^data:([^;]+);base64,(.+)$/i);
    if (match) {
      mime = normalize(match[1]).toLowerCase();
      base64 = normalize(match[2]);
    } else {
      base64 = normalize(dataUri);
    }
  } else if (typeof raw === "object") {
    mime = normalize(raw.mimeType || raw.mime || raw.contentType).toLowerCase();
    filename = sanitizeFilename(raw.filename || raw.name || fallbackName) || fallbackName;
    base64 = normalize(raw.base64 || raw.content || raw.data);
  }

  if (!base64) return null;

  try {
    const buffer = Buffer.from(base64, "base64");
    if (!buffer?.length) return null;
    if (buffer.length > MAX_ONBOARDING_DOC_BYTES) {
      return { error: `Each document must be ${Math.round(MAX_ONBOARDING_DOC_BYTES / (1024 * 1024))}MB or smaller` };
    }
    if (!allowedOnboardingMimeTypes.has(mime)) {
      return { error: "Document must be PDF, JPEG, PNG, or WEBP" };
    }
    return {
      buffer,
      mime,
      filename: sanitizeFilename(filename || fallbackName) || fallbackName,
    };
  } catch (_err) {
    return { error: "Invalid document encoding" };
  }
}

function parseJobCvDocument(raw, fallbackName) {
  if (!raw) return null;

  let mime = "";
  let filename = fallbackName;
  let base64 = "";

  if (typeof raw === "string") {
    const dataUri = raw.trim();
    const match = dataUri.match(/^data:([^;]+);base64,(.+)$/i);
    if (match) {
      mime = normalize(match[1]).toLowerCase();
      base64 = normalize(match[2]);
    } else {
      base64 = normalize(dataUri);
    }
  } else if (typeof raw === "object") {
    mime = normalize(raw.mimeType || raw.mime || raw.contentType).toLowerCase();
    filename = sanitizeFilename(raw.filename || raw.name || fallbackName) || fallbackName;
    base64 = normalize(raw.base64 || raw.content || raw.data);
  }

  if (!base64) return null;

  try {
    const buffer = Buffer.from(base64, "base64");
    if (!buffer?.length) return null;
    if (buffer.length > MAX_JOB_CV_BYTES) {
      return { error: `CV must be ${Math.round(MAX_JOB_CV_BYTES / (1024 * 1024))}MB or smaller` };
    }
    if (!allowedJobCvMimeTypes.has(mime)) {
      return { error: "CV must be PDF or DOCX" };
    }
    return {
      buffer,
      mime,
      filename: sanitizeFilename(filename || fallbackName) || fallbackName,
    };
  } catch (_err) {
    return { error: "Invalid CV encoding" };
  }
}

function normalizeVerificationStatus(value) {
  const status = normalize(value).toLowerCase();
  if (!status) return "pending";
  return ["pending", "approved", "rejected"].includes(status) ? status : "pending";
}

async function hasColumn(tableName, columnName) {
  const row = await db.one(
    `
    select exists (
      select 1
      from information_schema.columns
      where table_schema = 'public' and table_name = $1 and column_name = $2
    ) as ok
    `,
    [tableName, columnName]
  );
  return !!row.ok;
}

async function hasTable(tableName) {
  const row = await db.one(
    `
    select exists (
      select 1
      from information_schema.tables
      where table_schema = 'public' and table_name = $1
    ) as ok
    `,
    [normalize(tableName)]
  );
  return !!row.ok;
}

async function getLegalDocumentVersion(docKey) {
  const key = normalize(docKey).toLowerCase();
  if (!key) return null;
  try {
    const row = await db.oneOrNone(`select version from legal_documents where doc_key = $1`, [key]);
    const version = row?.version;
    return Number.isFinite(Number(version)) ? Number(version) : null;
  } catch (err) {
    // Not migrated yet.
    if (err?.code === "42P01") return null;
    throw err;
  }
}

async function listPublicTableColumns(tableName) {
  const rows = await db.any(
    `
    select column_name
    from information_schema.columns
    where table_schema = 'public' and table_name = $1::text
    `,
    [tableName]
  );
  return new Set(rows.map((row) => row.column_name));
}

async function getOnboardingColumns() {
  if (!onboardingColumnsPromise) {
    onboardingColumnsPromise = listPublicTableColumns("church_onboarding_requests").catch((err) => {
      onboardingColumnsPromise = null;
      throw err;
    });
  }
  return onboardingColumnsPromise;
}

async function supportsOnboardingEmailVerification() {
  const columns = await getOnboardingColumns();
  return ONBOARDING_EMAIL_VERIFICATION_COLUMNS.every((name) => columns.has(name));
}

function readFeeConfig() {
  const fixed = Number(process.env.PLATFORM_FEE_FIXED ?? DEFAULT_PLATFORM_FEE_FIXED);
  const pct = Number(process.env.PLATFORM_FEE_PCT ?? DEFAULT_PLATFORM_FEE_PCT);
  const superPct = Number(process.env.SUPERADMIN_CUT_PCT ?? DEFAULT_SUPERADMIN_CUT_PCT);
  return {
    fixed: Number.isFinite(fixed) ? fixed : DEFAULT_PLATFORM_FEE_FIXED,
    pct: Number.isFinite(pct) ? pct : DEFAULT_PLATFORM_FEE_PCT,
    superPct: Number.isFinite(superPct) ? superPct : DEFAULT_SUPERADMIN_CUT_PCT,
  };
}

function readCashFeeConfig() {
  const enabledRaw = String(process.env.CASH_RECORD_FEE_ENABLED ?? DEFAULT_CASH_RECORD_FEE_ENABLED).toLowerCase();
  const enabled = ["1", "true", "yes", "on"].includes(enabledRaw);
  const rate = Number(process.env.CASH_RECORD_FEE_RATE ?? DEFAULT_CASH_RECORD_FEE_RATE);
  return {
    enabled,
    rate: Number.isFinite(rate) && rate >= 0 ? rate : DEFAULT_CASH_RECORD_FEE_RATE,
  };
}

function buildFeeBreakdown(amountRaw) {
  const amount = toCurrencyNumber(amountRaw);
  const cfg = readFeeConfig();
  const platformFeeAmount = toCurrencyNumber(cfg.fixed + amount * cfg.pct);
  const amountGross = toCurrencyNumber(amount + platformFeeAmount);
  const superadminCutAmount = toCurrencyNumber(platformFeeAmount * cfg.superPct);
  return {
    amount,
    platformFeeAmount,
    platformFeePct: cfg.pct,
    platformFeeFixed: cfg.fixed,
    amountGross,
    superadminCutAmount,
    superadminCutPct: cfg.superPct,
  };
}

function buildCashFeeBreakdown(amountRaw) {
  const amount = toCurrencyNumber(amountRaw);
  const cashCfg = readCashFeeConfig();
  const superCfg = readFeeConfig();

  const platformFeePct = cashCfg.enabled ? cashCfg.rate : 0;
  const platformFeeFixed = 0;
  const platformFeeAmount = toCurrencyNumber(amount * platformFeePct);
  const amountGross = toCurrencyNumber(amount + platformFeeAmount);
  const superadminCutAmount = toCurrencyNumber(platformFeeAmount * superCfg.superPct);

  return {
    amount,
    platformFeeAmount,
    platformFeePct,
    platformFeeFixed,
    amountGross,
    superadminCutAmount,
    superadminCutPct: superCfg.superPct,
    cashFeeEnabled: cashCfg.enabled,
  };
}

function normalizeApiBaseUrl() {
  const base = String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function normalizeWebBaseUrl() {
  const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL || "https://churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function normalizeShareWebBaseUrl() {
  // Prefer churpay.com for share links/QR, but allow env override.
  return normalizeWebBaseUrl();
}

function parseIsoDate(value) {
  const v = normalize(value);
  if (!v) return "";
  return /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : "";
}

function normalizeAmountType(value) {
  const v = normalize(value).toUpperCase();
  return v === "OPEN" ? "OPEN" : "FIXED";
}

function normalizeEmploymentType(value) {
  const v = normalize(value).toUpperCase();
  return PUBLIC_JOB_EMPLOYMENT_TYPES.has(v) ? v : "";
}

function onboardingVerificationLink({ requestId, email, token }) {
  const base = normalizeWebBaseUrl();
  const params = new URLSearchParams();
  params.set("requestId", requestId);
  params.set("email", String(email || "").trim());
  params.set("token", String(token || "").trim());
  return `${base}/onboarding?${params.toString()}`;
}

function appendQueryParam(url, key, value) {
  if (!url || typeof value === "undefined" || value === null || value === "") return url;
  try {
    const parsed = new URL(url);
    parsed.searchParams.set(key, String(value));
    return parsed.toString();
  } catch (_err) {
    const sep = url.includes("?") ? "&" : "?";
    return `${url}${sep}${encodeURIComponent(String(key))}=${encodeURIComponent(String(value))}`;
  }
}

function renderVerificationResultHtml({ title, message, ok = false }) {
  const bg = ok ? "#052e16" : "#3f1111";
  const border = ok ? "#10b981" : "#ef4444";
  const headline = ok ? "#a7f3d0" : "#fecaca";
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>${title}</title>
  <style>
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif; background: #020617; color: #e2e8f0; }
    .wrap { min-height: 100vh; display: grid; place-items: center; padding: 20px; }
    .card { width: min(560px, 100%); border-radius: 16px; border: 1px solid ${border}; background: ${bg}; padding: 20px; box-sizing: border-box; }
    h1 { margin: 0 0 10px; font-size: 26px; color: ${headline}; }
    p { margin: 0; line-height: 1.45; font-size: 16px; }
  </style>
</head>
<body>
  <main class="wrap">
    <section class="card">
      <h1>${title}</h1>
      <p>${message}</p>
    </section>
  </main>
</body>
</html>`;
}

function getPayfastCallbackUrls(paymentIntentId, mPaymentId = null) {
  const baseUrl = normalizeApiBaseUrl();
  let returnUrl = `${baseUrl}/api/payfast/return`;
  let cancelUrl = `${baseUrl}/api/payfast/cancel`;
  const notifyUrl = `${baseUrl}/webhooks/payfast/itn`;

  returnUrl = appendQueryParam(returnUrl, "pi", paymentIntentId);
  cancelUrl = appendQueryParam(cancelUrl, "pi", paymentIntentId);
  returnUrl = appendQueryParam(returnUrl, "mp", mPaymentId);
  cancelUrl = appendQueryParam(cancelUrl, "mp", mPaymentId);

  return { returnUrl, cancelUrl, notifyUrl };
}

async function createCheckoutWithGateway(churchId, payload) {
  const gateway = await PaymentGatewayFactory.get(churchId);
  return gateway.createIntent({ churchId, ...payload });
}

function makeMpaymentId() {
  return "CP-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

function makeCashReference() {
  return "CASH-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

function nextSundayIsoDate() {
  // Use UTC so results are stable across servers.
  const now = new Date();
  const day = now.getUTCDay(); // 0=Sun..6=Sat
  const daysUntilSunday = (7 - day) % 7 || 7; // always in the future
  const next = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  next.setUTCDate(next.getUTCDate() + daysUntilSunday);
  return next.toISOString().slice(0, 10);
}

function sanitizeItemName(value) {
  return String(value || "")
    .normalize("NFKD")
    .replace(/[^\x20-\x7E]/g, "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 100);
}

async function sendChurchOnboardingVerificationEmail({
  requestId,
  churchName,
  adminFullName,
  adminEmail,
  challenge,
}) {
  const verifyLink = onboardingVerificationLink({
    requestId,
    email: adminEmail,
    token: challenge.token,
  });
  const mail = buildBrandedCodeEmail({
    subject: "Verify your Churpay church onboarding email",
    recipientName: adminFullName || "there",
    headline: "Verify Onboarding Email",
    intro: `You started onboarding for ${churchName || "your church"}.`,
    code: challenge.code,
    expiresAt: challenge.expiresAt.toISOString(),
    statusPill: "ONBOARDING VERIFY",
    details: [["Church", churchName || "Your church"], ["Request ID", String(requestId || "").trim()]],
    notes: ["Use this code once. If you did not request onboarding, ignore this email."],
    actionLabel: "Verify Email",
    actionUrl: verifyLink,
    webBaseUrl: normalizeWebBaseUrl(),
  });
  const delivery = await sendEmail({ to: adminEmail, subject: mail.subject, text: mail.text, html: mail.html });
  return { delivery, verifyLink };
}

async function sendChurchOnboardingPendingReviewEmail({ requestId }) {
  const hasOnboardingSubscriptionPlan = await hasColumn(
    "church_onboarding_requests",
    "subscription_plan_code"
  ).catch(() => false);
  const row = await db.oneOrNone(
    `
    select
      id,
      church_name,
      requested_join_code,
      admin_full_name,
      admin_email,
      ${
        hasOnboardingSubscriptionPlan
          ? "subscription_plan_code as \"subscriptionPlanCode\""
          : `'GROWTH_MONTHLY'::text as "subscriptionPlanCode"`
      }
    from church_onboarding_requests
    where id = $1
    `,
    [requestId]
  );
  if (!row) return { ok: false, skipped: true, reason: "not_found" };

  const churchName = normalize(row.church_name);
  const adminFullName = normalize(row.admin_full_name);
  const adminEmail = validateEmail(row.admin_email);
  const requestedJoinCode = normalize(row.requested_join_code).toUpperCase();
  if (!adminEmail) return { ok: false, skipped: true, reason: "missing_email" };

  const base = normalizeWebBaseUrl();
  const trackUrl = `${base}/onboarding?requestId=${encodeURIComponent(String(requestId))}`;
  const mail = buildBrandedInfoEmail({
    subject: "Churpay onboarding received (pending review)",
    recipientName: adminFullName || "there",
    headline: "Onboarding Received",
    intro: "Thanks for submitting your church onboarding on Churpay.",
    statusPill: "PENDING REVIEW",
    details: [
      ["Church", churchName || "Your church"],
      requestedJoinCode ? ["Requested join code", requestedJoinCode] : null,
      ["Selected plan", onboardingSubscriptionPlanLabel(row?.subscriptionPlanCode)],
      ["Status", "Pending review"],
    ].filter(Boolean),
    notes: ["You will get an email once your application is approved or rejected."],
    actionLabel: "Track Application",
    actionUrl: trackUrl,
    webBaseUrl: base,
  });

  const delivery = await sendEmail({ to: adminEmail, subject: mail.subject, text: mail.text, html: mail.html });
  return { ok: true, delivery, trackUrl };
}

async function getOnboardingVerificationRow(requestId) {
  return db.oneOrNone(
    `
    select
      id,
      church_name,
      admin_full_name,
      admin_email,
      verification_status,
      coalesce(admin_email_verified, false) as admin_email_verified,
      admin_email_verified_at,
      admin_email_verification_token_hash,
      admin_email_verification_code_hash,
      admin_email_verification_expires_at,
      admin_email_verification_sent_at,
      coalesce(admin_email_verification_attempts, 0) as admin_email_verification_attempts
    from church_onboarding_requests
    where id = $1
    `,
    [requestId]
  );
}

function normalizeOnboardingVerificationPayload(row) {
  if (!row) return null;
  return {
    id: row.id,
    churchName: row.church_name || null,
    adminFullName: row.admin_full_name || null,
    adminEmail: row.admin_email || null,
    verificationStatus: normalizeVerificationStatus(row.verification_status),
    adminEmailVerified: !!row.admin_email_verified,
    adminEmailVerifiedAt: row.admin_email_verified_at || null,
    adminEmailVerificationSentAt: row.admin_email_verification_sent_at || null,
  };
}

async function resolveOnboardingVerificationRequest(requestId, providedEmail = "") {
  const row = await getOnboardingVerificationRow(requestId);
  if (!row) return { error: "not_found" };

  const normalizedProvided = validateEmail(providedEmail);
  const normalizedStored = validateEmail(row.admin_email);
  if (normalizedProvided && normalizedStored && normalizedProvided !== normalizedStored) {
    return { error: "email_mismatch" };
  }

  return { row };
}

async function verifyOnboardingAdminEmail({ requestId, providedEmail = "", code = "", token = "" }) {
  const resolved = await resolveOnboardingVerificationRequest(requestId, providedEmail);
  if (resolved.error) return resolved;

  const row = resolved.row;
  if (row.admin_email_verified) return { alreadyVerified: true, row };
  if (verificationExpired(row.admin_email_verification_expires_at)) {
    return { error: "expired" };
  }

  const codeOk = code ? verificationCodeMatches(code, row.admin_email_verification_code_hash) : false;
  const tokenOk = token ? verificationTokenMatches(token, row.admin_email_verification_token_hash) : false;
  if (!codeOk && !tokenOk) return { error: "invalid" };

  const updated = await db.one(
    `
    update church_onboarding_requests
    set
      admin_email_verified = true,
      admin_email_verified_at = now(),
      admin_email_verification_token_hash = null,
      admin_email_verification_code_hash = null,
      admin_email_verification_expires_at = null,
      admin_email_verification_sent_at = now(),
      updated_at = now()
    where id = $1
    returning
      id,
      church_name,
      admin_full_name,
      admin_email,
      verification_status,
      coalesce(admin_email_verified, false) as admin_email_verified,
      admin_email_verified_at,
      admin_email_verification_sent_at
    `,
    [requestId]
  );

  return { ok: true, row: updated };
}

router.post("/contact", async (req, res) => {
  try {
    const fullName = normalize(req.body?.fullName);
    const churchName = normalize(req.body?.churchName);
    const email = validateEmail(req.body?.email);
    const phone = normalize(req.body?.phone);
    const message = normalize(req.body?.message);

    if (!fullName || !email || !message) {
      return res.status(400).json({ error: "fullName, email, and message are required" });
    }

    if (message.length > 3000) {
      return res.status(400).json({ error: "message is too long" });
    }

    const row = await db.one(
      `
      insert into public_contact_messages (full_name, church_name, email, phone, message, source)
      values ($1, nullif($2, ''), $3, nullif($4, ''), $5, 'website')
      returning id, created_at
      `,
      [fullName, churchName, email, phone, message]
    );

    return res.status(201).json({
      data: {
        id: row.id,
        status: "received",
      },
      meta: {
        createdAt: row.created_at,
      },
    });
  } catch (err) {
    console.error("[public/contact]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit contact message" });
  }
});

router.get("/book-demo/availability", async (req, res) => {
  try {
    const requestedDays = Number.parseInt(String(req.query?.days || "45"), 10);
    const days = Number.isFinite(requestedDays) ? Math.min(90, Math.max(7, requestedDays)) : 45;
    const rows = await db.any(
      `
      select
        to_char(preferred_date, 'YYYY-MM-DD') as "date",
        to_char(preferred_time, 'HH24:MI') as "time",
        upper(coalesce(booking_status, 'BOOKED')) as "status",
        count(*)::int as "count"
      from public_contact_messages
      where source = 'book-demo'
        and preferred_date is not null
        and preferred_time is not null
        and upper(coalesce(booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED')
        and preferred_date between current_date and (current_date + ($1::int * interval '1 day'))
      group by 1, 2, 3
      order by 1 asc, 2 asc
      `,
      [days]
    );

    const unavailableSlots = rows
      .map((row) => ({
        date: normalizeIsoDate(row?.date),
        time: normalizeIsoTime(row?.time),
        status: normalizeBookDemoStatus(row?.status),
        count: Number(row?.count || 1),
      }))
      .filter((slot) => slot.date && slot.time && BOOK_DEMO_ACTIVE_STATUSES.has(slot.status));

    const unavailableDateSet = new Set();
    const blockedTimesByDate = new Map();
    for (const slot of unavailableSlots) {
      unavailableDateSet.add(slot.date);
      if (!blockedTimesByDate.has(slot.date)) blockedTimesByDate.set(slot.date, new Set());
      blockedTimesByDate.get(slot.date).add(slot.time);
    }

    const unavailableDates = [...unavailableDateSet].sort();
    const fullyUnavailableDates = unavailableDates.filter(
      (date) => (blockedTimesByDate.get(date)?.size || 0) >= BOOK_DEMO_TIME_SLOTS.length
    );

    return res.json({
      ok: true,
      supportedTimeSlots: BOOK_DEMO_TIME_SLOTS,
      unavailableDates,
      fullyUnavailableDates,
      unavailableSlots,
      meta: {
        generatedAt: new Date().toISOString(),
        windowDays: days,
      },
    });
  } catch (err) {
    console.error("[public/book-demo/availability]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load demo booking availability" });
  }
});

router.post("/book-demo", async (req, res) => {
  try {
    const fullName = normalize(req.body?.fullName);
    const churchName = normalize(req.body?.churchName);
    const email = validateEmail(req.body?.email);
    const phone = normalizePhone(req.body?.phone);
    const preferredDate = normalizeIsoDate(req.body?.preferredDate || req.body?.preferredDay);
    const preferredTime = normalizeIsoTime(req.body?.preferredTime);
    const timezone = normalize(req.body?.timezone || req.body?.timeZone || "");
    const meetingType = normalize(req.body?.meetingType || req.body?.meetingChannel || "");
    const notes = normalize(req.body?.notes || req.body?.message || "");

    if (!fullName || !email || !preferredDate || !preferredTime) {
      return res.status(400).json({ error: "fullName, email, preferredDate, and preferredTime are required" });
    }

    if (!BOOK_DEMO_TIME_SLOTS.includes(preferredTime)) {
      return res.status(400).json({
        error: "preferredTime is invalid. Select an available booking slot.",
        supportedTimeSlots: BOOK_DEMO_TIME_SLOTS,
      });
    }

    const existingSlot = await db.oneOrNone(
      `
      select id
      from public_contact_messages
      where source = 'book-demo'
        and preferred_date = $1::date
        and preferred_time = $2::time
        and upper(coalesce(booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED')
      limit 1
      `,
      [preferredDate, preferredTime]
    );
    if (existingSlot?.id) {
      return res.status(409).json({
        error: "This demo slot is unavailable. Please choose another date or time.",
        code: "DEMO_SLOT_UNAVAILABLE",
        slot: {
          date: preferredDate,
          time: preferredTime,
        },
      });
    }

    const lines = [];
    lines.push("Book demo request");
    lines.push("");
    lines.push(`Name: ${fullName}`);
    if (churchName) lines.push(`Church: ${churchName}`);
    lines.push(`Email: ${email}`);
    if (phone) lines.push(`Phone: ${phone}`);
    if (preferredDate || preferredTime) {
      lines.push(`Preferred slot: ${preferredDate || "?"} ${preferredTime || ""}`.trim());
    }
    if (timezone) lines.push(`Timezone: ${timezone}`);
    if (meetingType) lines.push(`Meeting type: ${meetingType}`);
    if (notes) {
      lines.push("");
      lines.push("Notes:");
      lines.push(notes);
    }

    const message = lines.join("\n").slice(0, 3000);

    const row = await db.one(
      `
      insert into public_contact_messages (
        full_name,
        church_name,
        email,
        phone,
        message,
        source,
        preferred_date,
        preferred_time,
        timezone,
        meeting_type,
        booking_status
      )
      values (
        $1,
        nullif($2, ''),
        $3,
        nullif($4, ''),
        $5,
        'book-demo',
        $6::date,
        $7::time,
        nullif($8, ''),
        nullif($9, ''),
        'BOOKED'
      )
      returning id, created_at, preferred_date, preferred_time, timezone, meeting_type, booking_status
      `,
      [fullName, churchName, email, phone, message, preferredDate, preferredTime, timezone, meetingType]
    );

    const details = resolveBookDemoDetails({
      message,
      preferredDate: row?.preferred_date,
      preferredTime: row?.preferred_time,
      timezone: row?.timezone || timezone,
      meetingType: row?.meeting_type || meetingType,
      notes,
    });
    const webBaseUrl = normalizeWebBaseUrl();

    // Best-effort notify requester.
    try {
      const customerEmail = buildBookDemoCustomerEmail({
        mode: "received",
        fullName,
        churchName,
        preferredDate: details.preferredDate,
        preferredTime: details.preferredTime,
        timezone: details.timezone,
        meetingType: details.meetingType,
        notes: details.notes,
        bookingId: row?.id || "",
        webBaseUrl,
      });
      await sendEmail({
        to: email,
        subject: customerEmail.subject,
        text: customerEmail.text,
        html: customerEmail.html,
      });
    } catch (err) {
      console.error("[public/book-demo] requester email failed", err?.message || err, err?.stack);
    }

    // Best-effort notify super mailbox.
    const recipients = resolveBookDemoRecipients();
    for (const recipient of recipients) {
      try {
        const adminEmail = buildBookDemoAdminEmail({
          fullName,
          churchName,
          email,
          phone,
          preferredDate: details.preferredDate,
          preferredTime: details.preferredTime,
          timezone: details.timezone,
          meetingType: details.meetingType,
          notes: details.notes,
          bookingId: row?.id || "",
          webBaseUrl,
        });
        await sendEmail({
          to: recipient,
          subject: adminEmail.subject,
          text: adminEmail.text,
          html: adminEmail.html,
        });
      } catch (err) {
        console.error("[public/book-demo] notify email failed", recipient, err?.message || err, err?.stack);
      }
    }

    return res.status(201).json({
      data: {
        id: row.id,
        status: "received",
        bookingStatus: normalizeBookDemoStatus(row?.booking_status),
        slot: {
          date: details.preferredDate || normalizeIsoDate(row?.preferred_date),
          time: details.preferredTime || normalizeIsoTime(row?.preferred_time),
          timezone: details.timezone || "",
          meetingType: details.meetingType || "",
        },
      },
      meta: {
        createdAt: row.created_at,
      },
    });
  } catch (err) {
    if (err?.code === "23505") {
      return res.status(409).json({
        error: "This demo slot is unavailable. Please choose another date or time.",
        code: "DEMO_SLOT_UNAVAILABLE",
      });
    }
    console.error("[public/book-demo]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit demo booking request" });
  }
});

router.get("/legal-documents/:docKey", async (req, res) => {
  try {
    const docKey = normalize(req.params.docKey).toLowerCase();
    if (!docKey) return res.status(400).json({ error: "Document key is required" });
    if (!/^[a-z0-9_-]{1,64}$/.test(docKey)) return res.status(400).json({ error: "Invalid document key" });

    const row = await db.oneOrNone(
      `
      select
        doc_key as "key",
        title,
        body,
        version,
        updated_at as "updatedAt"
      from legal_documents
      where doc_key = $1
      `,
      [docKey]
    );
    if (!row) return res.status(404).json({ error: "Document not found" });
    return res.json({ data: row });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Legal documents upgrade in progress. Please retry shortly." });
    }
    console.error("[public/legal-documents]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load legal document" });
  }
});

// Public church search for member onboarding (no auth).
// Returns only safe fields needed to select a join code.
router.get("/churches/search", async (req, res) => {
  try {
    const query = normalize(req.query?.query || req.query?.q || "");
    const limitRaw = Number(req.query?.limit || 10);
    const limit = Number.isFinite(limitRaw) ? Math.max(1, Math.min(25, Math.floor(limitRaw))) : 10;

    if (query.length < 2) {
      return res.json({ churches: [], meta: { query, limit, returned: 0 } });
    }

    const rows = await db.any(
      `
      select id, name, join_code as "joinCode"
      from churches
      where coalesce(active, true) = true
        and (
          name ilike $1
          or join_code ilike $1
        )
      order by name asc
      limit $2
      `,
      [`%${query}%`, limit]
    );

    return res.json({
      churches: rows,
      meta: { query, limit, returned: rows.length },
    });
  } catch (err) {
    console.error("[public/churches/search]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to search churches" });
  }
});

router.get("/jobs", async (req, res) => {
  try {
    const search = normalize(req.query?.search);
    const churchId = normalize(req.query?.churchId);
    const employmentType = normalizeEmploymentType(req.query?.employmentType);
    const limitRaw = Number(req.query?.limit || 20);
    const offsetRaw = Number(req.query?.offset || 0);
    const limit = Number.isFinite(limitRaw) ? Math.max(1, Math.min(100, Math.floor(limitRaw))) : 20;
    const offset = Number.isFinite(offsetRaw) ? Math.max(0, Math.floor(offsetRaw)) : 0;

    if (churchId && !isUuid(churchId)) {
      return res.status(400).json({ error: "churchId must be a valid UUID" });
    }

    const where = [
      "j.status = 'PUBLISHED'",
      "(j.published_at is null or j.published_at <= now())",
      "(j.expires_at is null or j.expires_at > now())",
    ];
    const params = [];
    let idx = 1;

    if (churchId) {
      where.push(`j.church_id = $${idx}`);
      params.push(churchId);
      idx += 1;
    }

    if (employmentType) {
      where.push(`j.employment_type = $${idx}`);
      params.push(employmentType);
      idx += 1;
    }

    if (search) {
      where.push(
        `(coalesce(j.title, '') ilike $${idx} or coalesce(j.summary, '') ilike $${idx} or coalesce(j.location, '') ilike $${idx} or coalesce(j.department, '') ilike $${idx} or coalesce(c.name, '') ilike $${idx})`
      );
      params.push(`%${search}%`);
      idx += 1;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from job_adverts j
      left join churches c on c.id = j.church_id
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        j.id,
        j.title,
        j.slug,
        j.church_id as "churchId",
        c.name as "churchName",
        c.join_code as "churchJoinCode",
        j.employment_type as "employmentType",
        j.location,
        j.department,
        j.summary,
        j.description,
        j.requirements,
        j.application_url as "applicationUrl",
        j.application_email as "applicationEmail",
        j.published_at as "publishedAt",
        j.expires_at as "expiresAt",
        j.created_at as "createdAt",
        j.updated_at as "updatedAt"
      from job_adverts j
      left join churches c on c.id = j.church_id
      where ${where.join(" and ")}
      order by coalesce(j.published_at, j.created_at) desc, j.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    return res.json({
      jobs: rows,
      meta: {
        limit,
        offset,
        count: Number(countRow.count || 0),
        returned: rows.length,
      },
    });
  } catch (err) {
    console.error("[public/jobs] list", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load jobs" });
  }
});

router.get("/jobs/:slug", async (req, res) => {
  try {
    const slug = normalize(req.params?.slug);
    if (!slug) return res.status(400).json({ error: "slug is required" });

    const row = await db.oneOrNone(
      `
      select
        j.id,
        j.title,
        j.slug,
        j.church_id as "churchId",
        c.name as "churchName",
        c.join_code as "churchJoinCode",
        j.employment_type as "employmentType",
        j.location,
        j.department,
        j.summary,
        j.description,
        j.requirements,
        j.application_url as "applicationUrl",
        j.application_email as "applicationEmail",
        j.published_at as "publishedAt",
        j.expires_at as "expiresAt",
        j.created_at as "createdAt",
        j.updated_at as "updatedAt"
      from job_adverts j
      left join churches c on c.id = j.church_id
      where lower(j.slug) = lower($1)
        and j.status = 'PUBLISHED'
        and (j.published_at is null or j.published_at <= now())
        and (j.expires_at is null or j.expires_at > now())
      limit 1
      `,
      [slug]
    );
    if (!row) return res.status(404).json({ error: "Job not found" });

    return res.json({ job: row });
  } catch (err) {
    console.error("[public/jobs] detail", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load job" });
  }
});

router.post("/jobs/:slug/apply", async (req, res) => {
  try {
    const slug = normalize(req.params?.slug);
    if (!slug) return res.status(400).json({ error: "slug is required" });

    const job = await db.oneOrNone(
      `
      select
        j.id,
        j.title,
        j.slug,
        j.application_email as "applicationEmail",
        c.name as "churchName"
      from job_adverts j
      left join churches c on c.id = j.church_id
      where lower(j.slug) = lower($1)
        and j.status = 'PUBLISHED'
        and (j.published_at is null or j.published_at <= now())
        and (j.expires_at is null or j.expires_at > now())
      limit 1
      `,
      [slug]
    );
    if (!job) return res.status(404).json({ error: "Job not found" });

    const fullName = normalize(req.body?.fullName);
    const email = validateEmail(req.body?.email);
    const phone = normalizePhone(req.body?.phone);
    const message = normalize(req.body?.message || req.body?.coverLetter || req.body?.notes);

    const cvDocument = parseJobCvDocument(req.body?.cvDocument, "cv");

    if (!fullName || !email) {
      return res.status(400).json({ error: "fullName and email are required" });
    }
    if (!cvDocument) {
      return res.status(400).json({ error: "cvDocument is required" });
    }
    if (cvDocument?.error) {
      return res.status(400).json({ error: `CV error: ${cvDocument.error}` });
    }
    if (message.length > 4000) {
      return res.status(400).json({ error: "message is too long" });
    }

    const token = crypto.randomBytes(24).toString("base64url");
    const tokenHash = sha256Hex(token);
    const expiresAt = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000);

    const row = await db.one(
      `
      insert into job_applications (
        job_id,
        full_name,
        email,
        phone,
        message,
        cv_document,
        cv_filename,
        cv_mime,
        cv_download_token_hash,
        cv_download_expires_at,
        created_at
      ) values (
        $1, $2, $3, nullif($4, ''), nullif($5, ''),
        $6, $7, $8, $9, $10, now()
      )
      returning id, created_at
      `,
      [
        job.id,
        fullName,
        email,
        phone,
        message,
        cvDocument.buffer,
        cvDocument.filename,
        cvDocument.mime,
        tokenHash,
        expiresAt,
      ]
    );

    const publicBase = normalize(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
    const cvDownloadUrl = `${publicBase}/api/public/job-applications/${encodeURIComponent(row.id)}/cv?token=${encodeURIComponent(token)}`;

    // Best-effort notify the job contact (or super admin fallback).
    const destinationEmail = validateEmail(job.applicationEmail) || validateEmail(process.env.SUPER_ADMIN_EMAIL);
    if (destinationEmail) {
      const title = normalize(job.title) || "Job";
      const churchName = normalize(job.churchName) || "Churpay";
      const notifyLines = [
        "New job application received",
        "",
        `Role: ${title}`,
        `Church: ${churchName}`,
        "",
        `Applicant: ${fullName}`,
        `Email: ${email}`,
        phone ? `Phone: ${phone}` : "",
        message ? "" : "",
        message ? "Message:" : "",
        message ? message : "",
        "",
        `CV download: ${cvDownloadUrl}`,
      ].filter(Boolean);

      try {
        const adminMail = buildBrandedInfoEmail({
          subject: `Job application: ${title}`,
          recipientName: "Team",
          headline: "New Job Application",
          intro: `A new application was submitted for ${title}.`,
          statusPill: "NEW APPLICATION",
          details: [
            ["Role", title],
            ["Church", churchName],
            ["Applicant", fullName],
            ["Email", email],
            phone ? ["Phone", phone] : null,
            ["CV download", cvDownloadUrl],
          ].filter(Boolean),
          notes: message ? [message] : [],
          actionLabel: "Download CV",
          actionUrl: cvDownloadUrl,
          webBaseUrl: normalizeWebBaseUrl(),
        });
        await sendEmail({
          to: destinationEmail,
          subject: adminMail.subject,
          text: adminMail.text || notifyLines.join("\n"),
          html: adminMail.html,
        });
      } catch (err) {
        console.error("[public/jobs] application notify failed", err?.message || err, err?.stack);
      }
    }

    // Best-effort applicant confirmation.
    try {
      const applicantMail = buildBrandedInfoEmail({
        subject: "Churpay application received",
        recipientName: fullName || "there",
        headline: "Application Received",
        intro: `We received your application for "${job.title}".`,
        statusPill: "RECEIVED",
        details: [
          ["Role", normalize(job.title) || "Job"],
          ["Church", normalize(job.churchName) || "Churpay"],
        ],
        notes: ["We will contact you if you are shortlisted."],
        actionLabel: "View ChurPay",
        actionUrl: `${normalizeWebBaseUrl()}/`,
        webBaseUrl: normalizeWebBaseUrl(),
      });
      await sendEmail({
        to: email,
        subject: applicantMail.subject,
        text: applicantMail.text,
        html: applicantMail.html,
      });
    } catch (err) {
      console.error("[public/jobs] application confirm failed", err?.message || err, err?.stack);
    }

    return res.status(201).json({
      ok: true,
      data: {
        id: row.id,
        status: "submitted",
      },
      meta: {
        createdAt: row.created_at,
      },
    });
  } catch (err) {
    console.error("[public/jobs] apply error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit job application" });
  }
});

router.get("/job-applications/:applicationId/cv", async (req, res) => {
  try {
    const applicationId = normalize(req.params?.applicationId);
    const token = normalize(req.query?.token);
    if (!applicationId) return res.status(400).json({ error: "applicationId is required" });
    if (!isUuid(applicationId)) return res.status(400).json({ error: "applicationId must be a valid UUID" });
    if (!token) return res.status(400).json({ error: "token is required" });

    const row = await db.oneOrNone(
      `
      select
        cv_document as document,
        cv_filename as filename,
        cv_mime as mime,
        cv_download_token_hash as token_hash,
        cv_download_expires_at as expires_at
      from job_applications
      where id = $1
      `,
      [applicationId]
    );
    if (!row || !row.document) return res.status(404).json({ error: "CV not found" });

    const expiresAt = row.expires_at ? new Date(row.expires_at) : null;
    if (expiresAt && Number.isFinite(expiresAt.getTime()) && expiresAt.getTime() < Date.now()) {
      return res.status(410).json({ error: "Download link has expired" });
    }

    if (sha256Hex(token) !== String(row.token_hash || "")) {
      return res.status(403).json({ error: "Invalid download token" });
    }

    const safeFilename = String(row.filename || "cv").replace(/"/g, "");
    res.setHeader("Content-Type", row.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `attachment; filename="${safeFilename}"`);
    return res.status(200).send(row.document);
  } catch (err) {
    console.error("[public/job-applications] cv download error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to download CV" });
  }
});

router.get("/church-onboarding/join-code-suggestion", async (req, res) => {
  try {
    const churchName = normalize(req.query?.churchName);
    if (!churchName) return res.status(400).json({ error: "churchName is required" });

    const suggestedJoinCode = await ensureUniqueJoinCode({
      db,
      churchName,
      desiredJoinCode: null,
    });

    return res.json({
      data: {
        churchName,
        prefix: joinCodePrefixFromChurchName(churchName),
        suggestedJoinCode,
      },
    });
  } catch (err) {
    console.error("[public/church-onboarding/suggest]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to generate join code suggestion" });
  }
});

router.post("/church-onboarding", onboardingJsonParser, async (req, res) => {
  try {
    const churchName = normalize(req.body?.churchName);
    const requestedJoinCodeRaw = normalizeJoinCode(req.body?.requestedJoinCode);
    const adminFullName = normalize(req.body?.adminFullName);
    const adminPhone = normalizePhone(req.body?.adminPhone);
    const adminEmail = validateEmail(req.body?.adminEmail);
    const adminEmailConfirm = validateEmail(req.body?.adminEmailConfirm || req.body?.adminEmailConfirmation || req.body?.confirmAdminEmail);
    const adminPassword = typeof req.body?.adminPassword === "string" ? req.body.adminPassword : "";
    const adminPasswordConfirm = typeof req.body?.adminPasswordConfirm === "string" ? req.body.adminPasswordConfirm : "";
    const subscriptionPlanCode = normalizeOnboardingSubscriptionPlanCode(
      req.body?.subscriptionPlanCode || req.body?.planCode || req.body?.growthPlanCode
    );
    const payfastConnectRequested = parseBool(
      req.body?.activatePayments ?? req.body?.payfastConnectRequested ?? req.body?.connectPayfast,
      false
    );
    const payfastMerchantId = normalize(req.body?.payfastMerchantId ?? req.body?.merchantId);
    const payfastMerchantKey = normalize(req.body?.payfastMerchantKey ?? req.body?.merchantKey);
    const payfastPassphrase = normalize(req.body?.payfastPassphrase ?? req.body?.passphrase);
    const termsAccepted = parseBool(
      req.body?.acceptTerms ?? req.body?.termsAccepted ?? req.body?.acceptedTerms,
      false
    );
    const cookiesAccepted = parseBool(
      req.body?.acceptCookies ?? req.body?.cookiesAccepted ?? req.body?.acceptedCookies ?? req.body?.cookieConsent,
      false
    );

    const cipcDocument = parseUploadedDocument(req.body?.cipcDocument, "cipc-document");

    if (!churchName || !adminFullName || !adminPhone || !adminEmail) {
      return res.status(400).json({ error: "churchName, adminFullName, adminPhone, and adminEmail are required" });
    }
    if (!adminEmailConfirm) {
      return res.status(400).json({ error: "adminEmailConfirm is required" });
    }
    if (adminEmail !== adminEmailConfirm) {
      return res.status(400).json({ error: "Admin email confirmation does not match" });
    }
    if (!adminPassword || adminPassword.length < 8) {
      return res.status(400).json({ error: "adminPassword must be at least 8 characters" });
    }
    if (adminPassword !== adminPasswordConfirm) {
      return res.status(400).json({ error: "Admin password confirmation does not match" });
    }
    if (!termsAccepted) {
      return res.status(400).json({ error: "You must accept the Terms and Conditions to submit onboarding." });
    }
    if (!cookiesAccepted) {
      return res.status(400).json({ error: "You must accept cookie consent to submit onboarding." });
    }
    if (!cipcDocument) {
      return res.status(400).json({ error: "CIPC document is required" });
    }
    if (cipcDocument?.error) {
      return res.status(400).json({ error: `CIPC document error: ${cipcDocument.error}` });
    }
    if (payfastConnectRequested && (!payfastMerchantId || !payfastMerchantKey)) {
      return res.status(400).json({ error: "payfastMerchantId and payfastMerchantKey are required when Activate Payments is enabled" });
    }
    if (payfastConnectRequested && !hasSecretEncryptionKey()) {
      return res.status(503).json({
        error: "Payments activation is temporarily unavailable. Please contact support.",
      });
    }

    const hasOnboardingPasswordHash = await hasColumn("church_onboarding_requests", "admin_password_hash");
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasOnboardingSubscriptionPlan = await hasColumn(
      "church_onboarding_requests",
      "subscription_plan_code"
    ).catch(() => false);
    if (!hasOnboardingPasswordHash) {
      return res.status(503).json({ error: "Onboarding upgrade in progress. Please retry in a minute." });
    }
    if (!(await supportsOnboardingEmailVerification())) {
      return res.status(503).json({ error: "Onboarding verification upgrade in progress. Please retry shortly." });
    }
    if (!(await hasTable("legal_documents"))) {
      return res.status(503).json({ error: "Terms upgrade in progress. Please retry shortly." });
    }
    if (payfastConnectRequested && !hasOnboardingPayfastActivation) {
      return res.status(503).json({ error: "Payments activation upgrade in progress. Please retry shortly." });
    }

    const termsVersion = (await getLegalDocumentVersion("terms")) || 1;
    const cookieConsentVersion = (await getLegalDocumentVersion("privacy")) || termsVersion || 1;

    const requestedJoinCode =
      requestedJoinCodeRaw ||
      (await ensureUniqueJoinCode({
        db,
        churchName,
        desiredJoinCode: null,
      }));
    const adminPasswordHash = await bcrypt.hash(adminPassword, 10);
    const challenge = createVerificationChallenge();
    // Legacy onboarding schema still has additional onboarding document columns as NOT NULL.
    // Persist the CIPC file into those columns for backward compatibility.
    const persistedBankConfirmationDocument = {
      buffer: cipcDocument.buffer,
      filename: cipcDocument.filename,
      mime: cipcDocument.mime,
    };
    const encryptedPayfastMerchantKey = payfastConnectRequested ? encryptSecret(payfastMerchantKey) : "";
    const encryptedPayfastPassphrase =
      payfastConnectRequested && payfastPassphrase ? encryptSecret(payfastPassphrase) : "";

    const row = await db.tx(async (t) => {
      const inserted = await t.one(
        `
        insert into church_onboarding_requests (
          church_name,
          requested_join_code,
          admin_full_name,
          admin_phone,
          admin_email,
          admin_password_hash,
          cipc_document,
          cipc_filename,
          cipc_mime,
          bank_confirmation_document,
          bank_confirmation_filename,
          bank_confirmation_mime,
          admin_email_verified,
          admin_email_verified_at,
          admin_email_verification_token_hash,
          admin_email_verification_code_hash,
          admin_email_verification_expires_at,
          admin_email_verification_sent_at,
          admin_email_verification_attempts,
          verification_status,
          created_at,
          updated_at
        ) values (
          $1, $2, $3, $4, $5, $6,
          $7, $8, $9,
          $10, $11, $12,
          false, null, $13, $14, $15, now(), 0,
          'pending',
          now(),
          now()
        )
        returning id, requested_join_code as "requestedJoinCode", verification_status as "verificationStatus", created_at as "createdAt"
        `,
        [
          churchName,
          requestedJoinCode,
          adminFullName,
          adminPhone,
          adminEmail,
          adminPasswordHash,
          cipcDocument.buffer,
          cipcDocument.filename,
          cipcDocument.mime,
          persistedBankConfirmationDocument.buffer,
          persistedBankConfirmationDocument.filename,
          persistedBankConfirmationDocument.mime,
          challenge.tokenHash,
          challenge.codeHash,
          challenge.expiresAt,
        ]
      );

      try {
        await t.none(
          `
          update church_onboarding_requests
          set
            terms_accepted_at = now(),
            terms_version = $2,
            cookie_consent_at = now(),
            cookie_consent_version = $3
          where id = $1
          `,
          [inserted.id, termsVersion, cookieConsentVersion]
        );
      } catch (err) {
        // Backward-compatible if the terms columns aren't migrated yet.
        if (err?.code !== "42703" && err?.code !== "42P01") throw err;
      }

      if (hasOnboardingPayfastActivation) {
        await t.none(
          `
          update church_onboarding_requests
          set
            payfast_connect_requested = $2,
            payfast_merchant_id = case when $2 then nullif($3, '') else null end,
            payfast_merchant_key = case when $2 then nullif($4, '') else null end,
            payfast_passphrase = case when $2 then nullif($5, '') else null end,
            payfast_connect_status = case when $2 then 'pending' else null end,
            payfast_connect_error = null,
            payfast_connected_at = null
          where id = $1
          `,
          [
            inserted.id,
            payfastConnectRequested,
            payfastMerchantId,
            encryptedPayfastMerchantKey,
            encryptedPayfastPassphrase,
          ]
        );
      }

      if (hasOnboardingSubscriptionPlan && ONBOARDING_SUBSCRIPTION_PLAN_CODES.has(subscriptionPlanCode)) {
        await t.none(
          `
          update church_onboarding_requests
          set
            subscription_plan_code = $2,
            updated_at = now()
          where id = $1
          `,
          [inserted.id, subscriptionPlanCode]
        );
      }

      return inserted;
    });

    const emailDelivery = await sendChurchOnboardingVerificationEmail({
      requestId: row.id,
      churchName,
      adminFullName,
      adminEmail,
      challenge,
    });

    return res.status(201).json({
      data: {
        id: row.id,
        requestedJoinCode: row.requestedJoinCode,
        verificationStatus: row.verificationStatus,
        adminEmail,
        adminEmailVerified: false,
        subscriptionPlanCode,
        subscriptionPlanLabel: onboardingSubscriptionPlanLabel(subscriptionPlanCode),
        payfastConnectRequested,
        payfastConnectStatus: payfastConnectRequested ? "pending" : null,
        payfastMerchantIdMasked: payfastConnectRequested
          ? maskSecret(payfastMerchantId, { prefix: 3, suffix: 2 })
          : "",
      },
      meta: {
        createdAt: row.createdAt,
        verificationRequired: true,
        paymentsActivationRequested: payfastConnectRequested,
        verification: {
          channel: "email",
          email: adminEmail,
          expiresAt: challenge.expiresAt.toISOString(),
          provider: emailDelivery?.delivery?.provider || "log",
        },
      },
    });
  } catch (err) {
    if (err?.code === "PAYFAST_CREDENTIAL_ENCRYPTION_KEY_MISSING") {
      return res.status(503).json({ error: "Payments activation is temporarily unavailable. Please contact support." });
    }
    console.error("[public/church-onboarding]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit church onboarding request" });
  }
});

router.post("/church-onboarding/:requestId/verify-email", async (req, res) => {
  try {
    if (!(await supportsOnboardingEmailVerification())) {
      return res.status(503).json({ error: "Onboarding verification upgrade in progress. Please retry shortly." });
    }

    const requestId = normalize(req.params?.requestId);
    const email = validateEmail(req.body?.email || req.query?.email);
    const code = normalize(req.body?.code || req.query?.code);
    const token = normalize(req.body?.token || req.query?.token);

    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    if (!code && !token) return res.status(400).json({ error: "code or token is required" });

    const verified = await verifyOnboardingAdminEmail({
      requestId,
      providedEmail: email,
      code,
      token,
    });

    if (verified.error === "not_found") return res.status(404).json({ error: "Onboarding request not found" });
    if (verified.error === "email_mismatch") return res.status(400).json({ error: "Provided email does not match onboarding request" });
    if (verified.error === "expired") return res.status(400).json({ error: "Verification code has expired. Request a new code." });
    if (verified.error === "invalid") return res.status(400).json({ error: "Invalid verification code or link." });

    if (verified.alreadyVerified) {
      return res.json({
        ok: true,
        alreadyVerified: true,
        data: normalizeOnboardingVerificationPayload(verified.row),
      });
    }

    // Send a "pending review" email once, immediately after successful verification.
    // Do not block the response if email fails (EMAIL_DELIVERY_REQUIRED may be false).
    try {
      await sendChurchOnboardingPendingReviewEmail({ requestId });
    } catch (err) {
      console.error(
        "[public/church-onboarding] pending-review email failed",
        err?.message || err,
        err?.stack
      );
    }

    return res.json({
      ok: true,
      data: normalizeOnboardingVerificationPayload(verified.row),
    });
  } catch (err) {
    console.error("[public/church-onboarding] verify-email", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to verify onboarding email" });
  }
});

router.get("/church-onboarding/:requestId/verify-email", async (req, res) => {
  try {
    if (!(await supportsOnboardingEmailVerification())) {
      if (req.accepts("html")) {
        return res.status(503).send(
          renderVerificationResultHtml({
            title: "Verification unavailable",
            message: "Church onboarding verification is temporarily unavailable. Please try again shortly.",
            ok: false,
          })
        );
      }
      return res.status(503).json({ error: "Onboarding verification upgrade in progress. Please retry shortly." });
    }

    const requestId = normalize(req.params?.requestId);
    const email = validateEmail(req.query?.email);
    const code = normalize(req.query?.code);
    const token = normalize(req.query?.token);

    if (!requestId) {
      const message = "requestId is required";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }
    if (!isUuid(requestId)) {
      const message = "requestId must be a valid UUID";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }
    if (!code && !token) {
      const message = "code or token is required";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }

    const verified = await verifyOnboardingAdminEmail({
      requestId,
      providedEmail: email,
      code,
      token,
    });

    if (verified.error === "not_found") {
      const message = "Onboarding request not found";
      if (req.accepts("html")) {
        return res.status(404).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(404).json({ error: message });
    }
    if (verified.error === "email_mismatch") {
      const message = "Provided email does not match onboarding request";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }
    if (verified.error === "expired") {
      const message = "Verification code has expired. Request a new code.";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification expired", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }
    if (verified.error === "invalid") {
      const message = "Invalid verification code or link.";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }

    if (!verified.alreadyVerified) {
      try {
        await sendChurchOnboardingPendingReviewEmail({ requestId });
      } catch (err) {
        console.error(
          "[public/church-onboarding] pending-review email failed",
          err?.message || err,
          err?.stack
        );
      }
    }

    const payload = normalizeOnboardingVerificationPayload(verified.row);
    if (req.accepts("html")) {
      return res.status(200).send(
        renderVerificationResultHtml({
          title: verified.alreadyVerified ? "Already verified" : "Email verified",
          message: verified.alreadyVerified
            ? "Your admin email is already verified. Return to churpay.com/onboarding to track your request."
            : "Admin email verified successfully. Return to churpay.com/onboarding to track verification status.",
          ok: true,
        })
      );
    }

    return res.json({
      ok: true,
      alreadyVerified: !!verified.alreadyVerified,
      data: payload,
    });
  } catch (err) {
    console.error("[public/church-onboarding] verify-email-get", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to verify onboarding email" });
  }
});

router.post("/church-onboarding/:requestId/resend-verification", async (req, res) => {
  try {
    if (!(await supportsOnboardingEmailVerification())) {
      return res.status(503).json({ error: "Onboarding verification upgrade in progress. Please retry shortly." });
    }

    const requestId = normalize(req.params?.requestId);
    const email = validateEmail(req.body?.email || req.query?.email);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });

    const resolved = await resolveOnboardingVerificationRequest(requestId, email);
    if (resolved.error === "not_found") return res.status(404).json({ error: "Onboarding request not found" });
    if (resolved.error === "email_mismatch") return res.status(400).json({ error: "Provided email does not match onboarding request" });

    const current = resolved.row;
    if (current.admin_email_verified) {
      return res.json({
        ok: true,
        alreadyVerified: true,
        data: normalizeOnboardingVerificationPayload(current),
      });
    }

    const challenge = createVerificationChallenge();
    const updated = await db.one(
      `
      update church_onboarding_requests
      set
        admin_email_verification_token_hash = $2,
        admin_email_verification_code_hash = $3,
        admin_email_verification_expires_at = $4,
        admin_email_verification_sent_at = now(),
        admin_email_verification_attempts = coalesce(admin_email_verification_attempts, 0) + 1,
        updated_at = now()
      where id = $1
      returning
        id,
        church_name,
        admin_full_name,
        admin_email,
        verification_status,
        coalesce(admin_email_verified, false) as admin_email_verified,
        admin_email_verified_at,
        admin_email_verification_sent_at
      `,
      [requestId, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
    );

    const emailDelivery = await sendChurchOnboardingVerificationEmail({
      requestId: updated.id,
      churchName: updated.church_name,
      adminFullName: updated.admin_full_name,
      adminEmail: updated.admin_email,
      challenge,
    });

    return res.json({
      ok: true,
      data: {
        ...normalizeOnboardingVerificationPayload(updated),
        expiresAt: challenge.expiresAt.toISOString(),
      },
      meta: {
        provider: emailDelivery?.delivery?.provider || "log",
      },
    });
  } catch (err) {
    console.error("[public/church-onboarding] resend-verification", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to resend onboarding verification email" });
  }
});

router.get("/church-onboarding/:requestId", async (req, res) => {
  try {
    const requestId = normalize(req.params?.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });

    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasOnboardingSubscriptionPlan = await hasColumn(
      "church_onboarding_requests",
      "subscription_plan_code"
    ).catch(() => false);

    const row = await db.oneOrNone(
      `
      select
        id,
        church_name as "churchName",
        requested_join_code as "requestedJoinCode",
        admin_full_name as "adminFullName",
        admin_phone as "adminPhone",
        admin_email as "adminEmail",
        ${
          hasOnboardingSubscriptionPlan
            ? 'subscription_plan_code as "subscriptionPlanCode",'
            : `'GROWTH_MONTHLY'::text as "subscriptionPlanCode",`
        }
        coalesce(admin_email_verified, false) as "adminEmailVerified",
        admin_email_verified_at as "adminEmailVerifiedAt",
        admin_email_verification_sent_at as "adminEmailVerificationSentAt",
        verification_status as "verificationStatus",
        verification_note as "verificationNote",
        approved_church_id as "approvedChurchId",
        approved_admin_member_id as "approvedAdminMemberId",
        cipc_filename as "cipcFilename",
        cipc_mime as "cipcMime",
        octet_length(cipc_document) as "cipcBytes",
        ${
          hasOnboardingPayfastActivation
            ? 'coalesce(payfast_connect_requested, false) as "payfastConnectRequested",'
            : 'false as "payfastConnectRequested",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'payfast_connect_status as "payfastConnectStatus",'
            : 'null::text as "payfastConnectStatus",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'payfast_connect_error as "payfastConnectError",'
            : 'null::text as "payfastConnectError",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'payfast_connected_at as "payfastConnectedAt",'
            : 'null::timestamptz as "payfastConnectedAt",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'payfast_merchant_id as "payfastMerchantId",'
            : 'null::text as "payfastMerchantId",'
        }
        created_at as "createdAt",
        updated_at as "updatedAt",
        verified_at as "verifiedAt"
      from church_onboarding_requests
      where id = $1
      `,
      [requestId]
    );

    if (!row) return res.status(404).json({ error: "Onboarding request not found" });
    const { payfastMerchantId, ...safeRow } = row;

    return res.json({
      data: {
        ...safeRow,
        subscriptionPlanCode: normalizeOnboardingSubscriptionPlanCode(row?.subscriptionPlanCode),
        subscriptionPlanLabel: onboardingSubscriptionPlanLabel(row?.subscriptionPlanCode),
        payfastMerchantIdMasked: payfastMerchantId ? maskSecret(payfastMerchantId, { prefix: 3, suffix: 2 }) : "",
        verificationStatus: normalizeVerificationStatus(row.verificationStatus),
      },
    });
  } catch (err) {
    console.error("[public/church-onboarding] get", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load onboarding request" });
  }
});

router.get("/give/context", async (req, res) => {
  try {
    const joinCode = normalize(req.query?.joinCode).toUpperCase();
    const fundCode = normalize(req.query?.fund).toLowerCase();
    const amount = req.query?.amount;
    if (!joinCode) return res.status(400).json({ error: "joinCode is required" });

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode", created_at as "createdAt"
       from churches
       where upper(join_code)=upper($1)`,
      [joinCode]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    let funds = await db.manyOrNone(
      `select id, code, name, coalesce(active, true) as active, created_at as "createdAt"
       from funds
       where church_id=$1 and coalesce(active, true)=true
       order by name asc`,
      [church.id]
    );

    if (!funds.length) {
      await db.none(
        `insert into funds (church_id, code, name, active)
         values ($1, 'general', 'General Offering', true)
         on conflict (church_id, code) do update set active=true`,
        [church.id]
      );
      funds = await db.manyOrNone(
        `select id, code, name, coalesce(active, true) as active, created_at as "createdAt"
         from funds
         where church_id=$1 and coalesce(active, true)=true
         order by name asc`,
        [church.id]
      );
    }

    const selectedFund =
      funds.find((f) => f.code === fundCode) ||
      funds.find((f) => f.code === "general") ||
      funds[0] ||
      null;

    const parsedAmount = amount ? parseAmount(amount) : null;

    res.json({
      data: {
        church,
        fund: selectedFund,
        funds,
        pricing: readFeeConfig(),
        cashPricing: readCashFeeConfig(),
        suggestedAmount: parsedAmount,
        webLink: `${normalizeWebBaseUrl()}/g/${encodeURIComponent(church.joinCode)}${selectedFund ? `?fund=${encodeURIComponent(selectedFund.code)}` : ""}`,
      },
      meta: {
        joinCode: church.joinCode,
      },
    });
  } catch (err) {
    console.error("[public/give/context]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load giving context" });
  }
});

// Public context for shareable giving links (no login).
router.get("/giving-links/:token", async (req, res) => {
  try {
    const token = normalize(req.params?.token);
    if (!token) return res.status(400).json({ error: "token is required" });

    const row = await db.oneOrNone(
      `
      select
        gl.id,
        gl.token,
        gl.amount_type as "amountType",
        gl.amount_fixed as "amountFixed",
        gl.currency,
        gl.message,
        gl.status,
        gl.expires_at as "expiresAt",
        gl.max_uses as "maxUses",
        gl.use_count as "useCount",
        gl.created_at as "createdAt",
        c.id as "churchId",
        c.name as "churchName",
        c.join_code as "churchJoinCode",
        f.id as "fundId",
        f.code as "fundCode",
        f.name as "fundName",
        coalesce(f.active, true) as "fundActive"
      from giving_links gl
      join churches c on c.id = gl.church_id
      join funds f on f.id = gl.fund_id
      where gl.token = $1
      limit 1
      `,
      [token]
    );
    if (!row) return res.status(404).json({ error: "Link not found" });
    if (!row.fundActive) return res.status(400).json({ error: "Fund is inactive" });

    const expiresAtMs = new Date(row.expiresAt).getTime();
    const expired = Number.isFinite(expiresAtMs) && expiresAtMs <= Date.now();
    const usedOut = Number(row.useCount || 0) >= Number(row.maxUses || 1);
    const active = String(row.status || "").toUpperCase() === "ACTIVE";

    let status = String(row.status || "ACTIVE").toUpperCase();
    if (active && expired) status = "EXPIRED";
    if (active && usedOut) status = "PAID";

    return res.json({
      data: {
        id: row.id,
        token: row.token,
        amountType: normalizeAmountType(row.amountType),
        amountFixed: row.amountFixed === null ? null : Number(row.amountFixed),
        currency: row.currency || "ZAR",
        message: row.message || null,
        status: status.toLowerCase(),
        expiresAt: row.expiresAt,
        shareUrl: `${normalizeShareWebBaseUrl()}/l/${encodeURIComponent(row.token)}`,
        church: { id: row.churchId, name: row.churchName, joinCode: row.churchJoinCode },
        fund: { id: row.fundId, code: row.fundCode, name: row.fundName },
        pricing: readFeeConfig(),
      },
      meta: {
        token: row.token,
      },
    });
  } catch (err) {
    console.error("[public/giving-links/context]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load giving link" });
  }
});

router.post("/giving-links/:token/pay", async (req, res) => {
  try {
    const token = normalize(req.params?.token);
    if (!token) return res.status(400).json({ error: "token is required" });

    const payerName = normalize(req.body?.payerName);
    const payerPhone = normalizePhone(req.body?.payerPhone);
    const payerEmail = validateEmail(req.body?.payerEmail);
    const notes = typeof req.body?.notes === "string" ? req.body.notes.trim().slice(0, 500) : null;
    const serviceDate = parseIsoDate(req.body?.serviceDate) || null;

    if (!payerName || !payerPhone) {
      return res.status(400).json({ error: "payerName and payerPhone are required" });
    }

    const link = await db.oneOrNone(
      `
      select
        gl.id,
        gl.requester_member_id as "requesterMemberId",
        gl.church_id as "churchId",
        gl.fund_id as "fundId",
        gl.amount_type as "amountType",
        gl.amount_fixed as "amountFixed",
        gl.status,
        gl.expires_at as "expiresAt",
        gl.max_uses as "maxUses",
        gl.use_count as "useCount",
        c.name as "churchName",
        c.join_code as "churchJoinCode",
        f.code as "fundCode",
        f.name as "fundName",
        coalesce(f.active,true) as "fundActive"
      from giving_links gl
      join churches c on c.id = gl.church_id
      join funds f on f.id = gl.fund_id
      where gl.token = $1
      limit 1
      `,
      [token]
    );
    if (!link) return res.status(404).json({ error: "Link not found" });
    if (!link.fundActive) return res.status(400).json({ error: "Fund is inactive" });

    const expiresAtMs = new Date(link.expiresAt).getTime();
    if (Number.isFinite(expiresAtMs) && expiresAtMs <= Date.now()) return res.status(400).json({ error: "Link expired" });
    if (String(link.status || "").toUpperCase() !== "ACTIVE") return res.status(400).json({ error: "Link is not active" });
    if (Number(link.useCount || 0) >= Number(link.maxUses || 1)) return res.status(400).json({ error: "Link already used" });

    const amountType = normalizeAmountType(link.amountType);
    const amount = amountType === "OPEN" ? parseAmount(req.body?.amount) : toCurrencyNumber(link.amountFixed);
    if (!amount || amount <= 0) return res.status(400).json({ error: "Invalid amount" });

    const pricing = buildFeeBreakdown(amount);
    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${link.churchName} - ${link.fundName}`);
    const nameFirst = payerName.split(/\s+/).filter(Boolean)[0] || "Guest";

    const intent = await db.one(
      `insert into payment_intents (
        church_id, fund_id, amount, currency, status,
        member_name, member_phone,
        payer_name, payer_phone, payer_email, payer_type,
        channel, provider, provider_payment_id, m_payment_id, item_name,
        platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        source, giving_link_id, on_behalf_of_member_id,
        service_date, notes, provider_intent_ref, metadata,
        created_at, updated_at
      ) values (
        $1,$2,$3,'ZAR','PENDING',
        $4,$5,
        $6,$7,$8,'on_behalf',
        'web','payfast',null,$9,$10,
        $11,$12,$13,$14,$15,$16,
        'SHARE_LINK',$17,$18,
        $19,$20,$9,$21::jsonb,
        now(),now()
      ) returning id`,
      [
        link.churchId,
        link.fundId,
        pricing.amount,
        payerName,
        payerPhone,
        payerName,
        payerPhone,
        payerEmail || null,
        mPaymentId,
        itemName,
        pricing.platformFeeAmount,
        pricing.platformFeePct,
        pricing.platformFeeFixed,
        pricing.amountGross,
        pricing.superadminCutAmount,
        pricing.superadminCutPct,
        link.id,
        link.requesterMemberId,
        serviceDate,
        notes,
        JSON.stringify({
          source: "SHARE_LINK",
          churchId: link.churchId,
          fundId: link.fundId,
          givingLinkId: link.id,
          onBehalfOfMemberId: link.requesterMemberId || null,
        }),
      ]
    );

    const callbacks = getPayfastCallbackUrls(intent.id, mPaymentId);

    let checkoutResult = null;
    try {
      checkoutResult = await createCheckoutWithGateway(link.churchId, {
        amount: pricing.amountGross,
        currency: "ZAR",
        source: "SHARE_LINK",
        metadata: {
          paymentIntentId: intent.id,
          givingLinkId: link.id,
          fundId: link.fundId,
          onBehalfOfMemberId: link.requesterMemberId || null,
        },
        providerIntentRef: mPaymentId,
        itemName,
        returnUrl: callbacks.returnUrl,
        cancelUrl: callbacks.cancelUrl,
        notifyUrl: callbacks.notifyUrl,
        reference1: link.churchId,
        reference2: link.fundId,
        payerName: nameFirst,
        payerEmail: payerEmail || undefined,
      });
    } catch (err) {
      if (err?.code === "PAYFAST_NOT_CONNECTED") {
        return res.status(503).json({
          error: "Payments are not activated for this church. Ask your church admin to connect PayFast.",
          code: "PAYFAST_NOT_CONNECTED",
        });
      }
      throw err;
    }
    const checkoutUrl = checkoutResult.checkoutUrl;

    return res.status(201).json({
      data: {
        paymentIntentId: intent.id,
        mPaymentId,
        checkoutUrl,
        amount: pricing.amount,
        processingFee: pricing.platformFeeAmount,
        totalCharged: pricing.amountGross,
        currency: "ZAR",
        church: { id: link.churchId, name: link.churchName, joinCode: link.churchJoinCode },
        fund: { id: link.fundId, code: link.fundCode, name: link.fundName },
      },
      meta: {
        payerType: "on_behalf",
        provider: checkoutResult.provider || "payfast",
        source: "SHARE_LINK",
      },
    });
  } catch (err) {
    console.error("[public/giving-links/pay]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to start payment" });
  }
});

router.post("/give/payment-intents", async (req, res) => {
  try {
    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const fundCode = normalize(req.body?.fundCode).toLowerCase();
    const fundId = normalize(req.body?.fundId);
    const payerName = normalize(req.body?.payerName);
    const payerPhone = normalize(req.body?.payerPhone);
    const payerEmail = validateEmail(req.body?.payerEmail);
    const channel = "web";
    const amount = parseAmount(req.body?.amount);

    if (!joinCode || !payerName || !payerPhone || !amount) {
      return res.status(400).json({ error: "joinCode, payerName, payerPhone and amount are required" });
    }

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode"
       from churches
       where upper(join_code)=upper($1)`,
      [joinCode]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    let fund = null;
    if (fundId) {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where id=$1 and church_id=$2`,
        [fundId, church.id]
      );
    } else if (fundCode) {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where church_id=$1 and lower(code)=lower($2)`,
        [church.id, fundCode]
      );
    } else {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where church_id=$1 and lower(code)='general'`,
        [church.id]
      );
      if (!fund) {
        fund = await db.oneOrNone(
          `select id, code, name, coalesce(active, true) as active
           from funds where church_id=$1 and coalesce(active, true)=true
           order by name asc limit 1`,
          [church.id]
        );
      }
    }

    if (!fund) return res.status(404).json({ error: "Fund not found" });
    if (!fund.active) return res.status(400).json({ error: "Fund is inactive" });

    const pricing = buildFeeBreakdown(amount);
    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${church.name} - ${fund.name}`);
    const nameFirst = payerName.split(/\s+/).filter(Boolean)[0] || "Guest";

    const intent = await db.one(
      `insert into payment_intents (
        church_id, fund_id, amount, currency, status,
        member_name, member_phone,
        payer_name, payer_phone, payer_email, payer_type,
        channel, provider, provider_payment_id, m_payment_id, item_name,
        platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        source, provider_intent_ref, metadata,
        created_at, updated_at
      ) values (
        $1,$2,$3,'ZAR','PENDING',
        $4,$5,
        $6,$7,$8,'visitor',
        $9,'payfast',null,$10,$11,
        $12,$13,$14,$15,$16,$17,
        'PUBLIC_GIVE',$10,$18::jsonb,
        now(),now()
      ) returning id`,
      [
        church.id,
        fund.id,
        pricing.amount,
        payerName,
        payerPhone,
        payerName,
        payerPhone,
        payerEmail || null,
        channel,
        mPaymentId,
        itemName,
        pricing.platformFeeAmount,
        pricing.platformFeePct,
        pricing.platformFeeFixed,
        pricing.amountGross,
        pricing.superadminCutAmount,
        pricing.superadminCutPct,
        JSON.stringify({
          source: "PUBLIC_GIVE",
          churchId: church.id,
          fundId: fund.id,
          joinCode,
        }),
      ]
    );

    const callbacks = getPayfastCallbackUrls(intent.id, mPaymentId);

    let checkoutResult = null;
    try {
      checkoutResult = await createCheckoutWithGateway(church.id, {
        amount: pricing.amountGross,
        currency: "ZAR",
        source: "PUBLIC_GIVE",
        metadata: { paymentIntentId: intent.id, fundId: fund.id, joinCode },
        providerIntentRef: mPaymentId,
        itemName,
        returnUrl: callbacks.returnUrl,
        cancelUrl: callbacks.cancelUrl,
        notifyUrl: callbacks.notifyUrl,
        reference1: church.id,
        reference2: fund.id,
        payerName: nameFirst,
        payerEmail: payerEmail || undefined,
      });
    } catch (err) {
      if (err?.code === "PAYFAST_NOT_CONNECTED") {
        return res.status(503).json({
          error: "Payments are not activated for this church. Ask your church admin to connect PayFast.",
          code: "PAYFAST_NOT_CONNECTED",
        });
      }
      throw err;
    }
    const checkoutUrl = checkoutResult.checkoutUrl;

    return res.status(201).json({
      data: {
        paymentIntentId: intent.id,
        mPaymentId,
        checkoutUrl,
        amount: pricing.amount,
        processingFee: pricing.platformFeeAmount,
        totalCharged: pricing.amountGross,
        currency: "ZAR",
        church: { id: church.id, name: church.name, joinCode: church.joinCode },
        fund: { id: fund.id, code: fund.code, name: fund.name },
      },
      meta: {
        payerType: "visitor",
        provider: checkoutResult.provider || "payfast",
      },
    });
  } catch (err) {
    console.error("[public/give/payment-intents]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to start payment" });
  }
});

// Visitor cash records (no processor): visitor records a cash gift for admin confirmation.
router.post("/give/cash-givings", async (req, res) => {
  try {
    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const fundCode = normalize(req.body?.fundCode).toLowerCase();
    const fundId = normalize(req.body?.fundId);
    const payerName = normalize(req.body?.payerName);
    const payerPhone = normalizePhone(req.body?.payerPhone);
    const payerEmail = validateEmail(req.body?.payerEmail);
    const notes = normalize(req.body?.notes).slice(0, 500);
    const channel = "web";
    const amount = parseAmount(req.body?.amount);
    const serviceDate = parseIsoDate(req.body?.serviceDate) || nextSundayIsoDate();

    if (!joinCode || !payerName || !payerPhone || !amount) {
      return res.status(400).json({ error: "joinCode, payerName, payerPhone and amount are required" });
    }

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode"
       from churches
       where upper(join_code)=upper($1)`,
      [joinCode]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    let fund = null;
    if (fundId) {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where id=$1 and church_id=$2`,
        [fundId, church.id]
      );
    } else if (fundCode) {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where church_id=$1 and lower(code)=lower($2)`,
        [church.id, fundCode]
      );
    } else {
      fund = await db.oneOrNone(
        `select id, code, name, coalesce(active, true) as active
         from funds where church_id=$1 and lower(code)='general'`,
        [church.id]
      );
      if (!fund) {
        fund = await db.oneOrNone(
          `select id, code, name, coalesce(active, true) as active
           from funds where church_id=$1 and coalesce(active, true)=true
           order by name asc limit 1`,
          [church.id]
        );
      }
    }

    if (!fund) return res.status(404).json({ error: "Fund not found" });
    if (!fund.active) return res.status(400).json({ error: "Fund is inactive" });

    const pricing = buildCashFeeBreakdown(amount);
    const reference = makeCashReference();
    const itemName = sanitizeItemName(`${church.name} - ${fund.name} (Cash)`);

    const intent = await db.one(
      `insert into payment_intents (
        church_id, fund_id, amount, currency, status,
        member_name, member_phone,
        payer_name, payer_phone, payer_email, payer_type,
        channel, provider, provider_payment_id, m_payment_id, item_name,
        platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        source,
        service_date, notes, cash_verified_by_admin,
        created_at, updated_at
      ) values (
        $1,$2,$3,'ZAR','PREPARED',
        $4,$5,
        $6,$7,$8,'visitor',
        $9,'cash',null,$10,$11,
        $12,$13,$14,$15,$16,$17,
        'CASH',
        $18,$19,false,
        now(),now()
      ) returning id, status, amount, amount_gross, platform_fee_amount, created_at`,
      [
        church.id,
        fund.id,
        pricing.amount,
        payerName,
        payerPhone,
        payerName,
        payerPhone,
        payerEmail || null,
        channel,
        reference,
        itemName,
        pricing.platformFeeAmount,
        pricing.platformFeePct,
        pricing.platformFeeFixed,
        pricing.amountGross,
        pricing.superadminCutAmount,
        pricing.superadminCutPct,
        serviceDate,
        notes || null,
      ]
    );

    const txRow = await db.one(
      `
      insert into transactions (
        church_id, fund_id, payment_intent_id,
        amount, platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        payer_name, payer_phone, payer_email, payer_type,
        reference, channel, provider, provider_payment_id, created_at
      ) values (
        $1,$2,$3,
        $4,$5,$6,$7,$8,$9,$10,
        $11,$12,$13,'visitor',
        $14,$15,'cash',null,now()
      ) returning id, reference, created_at
      `,
      [
        church.id,
        fund.id,
        intent.id,
        pricing.amount,
        pricing.platformFeeAmount,
        pricing.platformFeePct,
        pricing.platformFeeFixed,
        pricing.amountGross,
        pricing.superadminCutAmount,
        pricing.superadminCutPct,
        payerName,
        payerPhone,
        payerEmail || null,
        reference,
        channel,
      ]
    );

    try {
      await upsertChurchDonor({
        churchId: church.id,
        payerName,
        payerEmail: payerEmail || null,
        payerPhone,
        amount: pricing.amount,
        paymentIntentId: intent.id,
        transactionId: txRow.id,
        source: "CASH",
      });
    } catch (err) {
      console.error("[public/give/cash-givings] donor upsert failed", err?.message || err);
    }

    // Best-effort: notify church staff to confirm the cash record.
    try {
      const staff = await db.manyOrNone(
        `
        select id
        from members
        where church_id=$1 and lower(role) in ('admin','accountant','finance','pastor','volunteer','usher')
        `,
        [church.id]
      );
      const amount = toCurrencyNumber(pricing.amount || 0);
      for (const staffMember of staff) {
        await createNotification({
          memberId: staffMember.id,
          type: "CASH_RECORDED",
          title: "Cash giving recorded",
          body: `${payerName || "A visitor"} recorded R ${amount.toFixed(2)} cash to ${fund.name} (PREPARED).`,
          data: {
            paymentIntentId: intent.id,
            transactionId: txRow.id,
            reference,
            churchId: church.id,
            fundId: fund.id,
            amount,
            status: "PREPARED",
            provider: "cash",
            payerType: "visitor",
            serviceDate,
            requiresAdminConfirmation: true,
          },
        });
      }
    } catch (err) {
      console.error("[public/give/cash-givings] notify staff failed", err?.message || err);
    }

    return res.status(201).json({
      data: {
        paymentIntentId: intent.id,
        transactionId: txRow.id,
        reference: txRow.reference,
        method: "CASH",
        status: intent.status,
        amount: Number(intent.amount),
        pricing: {
          donationAmount: pricing.amount,
          churpayFee: pricing.platformFeeAmount,
          totalCharged: pricing.amountGross,
          feeEnabled: pricing.cashFeeEnabled,
          feeRate: pricing.platformFeePct,
        },
        serviceDate,
        church: { id: church.id, name: church.name, joinCode: church.joinCode },
        fund: { id: fund.id, code: fund.code, name: fund.name },
        createdAt: txRow.created_at,
      },
      meta: {
        payerType: "visitor",
        provider: "cash",
        requiresAdminConfirmation: true,
      },
    });
  } catch (err) {
    console.error("[public/give/cash-givings]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to record cash giving" });
  }
});

export default router;
