import { cardGiftsWaiting, cardPayoutRow, cardPayoutStatus, listCardPayouts, mergePayoutRows } from "./card-giving-payments.js";
import { applyOnboardingLook } from "./church-look.js";
import { createSupportRepliesRouter } from "./routes.support-continuity.js";
import { createOnboardingDocumentAsksRouter, listDocumentAsks } from "./routes.onboarding-document-asks.js";
import { applyBranchPriceToCardSubscription, branchPriceCheck } from "./branch-billing.js";
import { createSalesCrmRouter } from "./routes.super-sales.js";
import { createFinanceRouter } from "./routes.super-finance.js";
import { createBoardRouter } from "./routes.super-board.js";
import { createKidBandsRouter } from "./routes.super-kid-bands.js";
import { createCardGivingRouter } from "./routes.super-card-giving.js";
import { createAppStatsRouter } from "./routes.super-app-stats.js";
import { createTodayRouter } from "./routes.super-today.js";
import { createOwnerTodosRouter } from "./routes.super-owner-todos.js";
import { createHrRouter } from "./routes.super-hr.js";
import { createStaffRouter } from "./routes.super-staff.js";
import { createDriftRouter } from "./routes.super-drift.js";
import { createBroadcastRouter } from "./routes.super-broadcasts.js";
import { createCompanyRouter } from "./routes.super-company.js";
import { createStreamRouter } from "./routes.super-stream.js";
import { delegatedApproval } from "./approvals.js";
import { churAiHandler, superSafetyIdentifier, churAiAllowanceFor } from "./routes.ai.js";
import express from "express";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import {
  authenticateSuperAdmin,
  getResolvedSuperAdminConfig,
  getSuperAdminConfig,
  loadSalesRepForSignIn,
  normalizeSuperRole,
  persistSuperAdminPasswordHash,
  requireSuperAdmin,
  requireSuperRole,
  signSuperToken,
  superProfileName,
} from "./auth.js";
import { db } from "./db.js";
import { ensureUniqueJoinCode } from "./join-code.js";
import { sendEmail } from "./email-delivery.js";
import { sendPastorWelcome } from "./pastor-welcome-email.js";
import { buildBrandedCodeEmail, buildBrandedInfoEmail } from "./email-branding.js";
import { buildChurchGivingNotice } from "./church-giving-notice.js";
import {
  createVerificationChallenge,
  hashVerificationValue,
  verificationExpired,
  verificationTokenMatches,
} from "./email-verification.js";
import { connectChurchPaymentProviderCredentials, validatePaymentProviderConnection } from "./payments/provider-admin-service.js";
import { decryptSecret, encryptSecret, hasSecretEncryptionKey, maskSecret } from "./secrets-crypto.js";
import {
  issueLoginTwoFactorChallenge,
  resendLoginTwoFactorChallenge,
  superTwoFactorEnabled,
  verifyLoginTwoFactorChallenge,
} from "./login-two-factor.js";
import { buildBookDemoCustomerEmail, resolveBookDemoDetails } from "./book-demo-email.js";
import {
  churchSubscriptionPlanConfig,
  DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS,
  loadChurchSubscription,
  setChurchSubscriptionPriceOverride,
  startChurchTrialSubscription,
} from "./church-subscriptions.js";
import {
  connectChurchPaystackSubaccount,
  disablePaystackSubscriptionByCode,
  disconnectChurchPaystackSubaccount,
  getChurchPaystackStatus,
  getPrimaryChurchPaystackBankAccount,
  autoConnectChurchPaystackAfterApproval,
  listPaystackBanks,
  resolvePaystackBankAccount,
} from "./paystack-church.js";
import { readPlatformFeeConfigForTier } from "./platform-fees.js";
import {
  platformTierSupportsChurchLife,
  platformTierSupportsPayroll,
  serializePlatformTierCatalog,
  serializePlatformTierEntitlements,
} from "./platform-features.js";
import { assertChurchCanAddMember, isMemberCapacityLimitError } from "./platform-member-limits.js";
import { validateChurchSettlementAccountName } from "./settlement-kyb.js";
import { onboardingReadiness, onboardingDocumentFor, maskIdNumber, autoCheckOnboardingBank, normalizeRegistrationNumber, normalizeSaIdNumber, isPaystackBalanceError, PAYSTACK_BALANCE_MESSAGE } from "./onboarding-checks.js";
import { recordTransactionRefundRequest, requestTransactionRefund } from "./payment-refunds.js";
import { listOpenEmailBounces, resolveEmailBounce } from "./email-bounces.js";
import { listOpenAppErrors, resolveAppError } from "./error-tracking.js";
import {
  buildSubscriptionInvoicePdf,
  getSubscriptionInvoice,
  issueSubscriptionInvoice,
  listSubscriptionInvoices,
  loadBillingSettings,
  markSubscriptionInvoicePaid,
  recordCurrentCardPeriodInvoice,
  saveBillingSettings,
  sendSubscriptionInvoiceEmail,
  subscriptionInvoicePdfUrl,
  voidSubscriptionInvoice,
} from "./subscription-invoices.js";
import {
  resolvePayoutRecipients,
  sendPayoutFailedEmail,
  sendPayoutInitiatedEmail,
  sendPayoutSuccessEmail,
} from "./payout-notification-email.js";

const router = express.Router();

const MAX_ONBOARDING_DOC_BYTES = 10 * 1024 * 1024;
const CHURCH_OPERATIONS_STATUS_DEFAULT = "INACTIVE";
const CHURCH_OPERATIONS_STATUS_VALUES = new Set(["INACTIVE", "PENDING", "ACTIVE", "PAST_DUE", "GRACE", "CANCELLED"]);
const CHURCH_OPERATIONS_MANUAL_STATUS_VALUES = new Set(["PAST_DUE", "GRACE", "CANCELLED"]);
const CHURCH_OPERATIONS_PLAN_DEFAULT = "churpay_growth_monthly_499";
const CHURCH_OPERATIONS_PRICE_CENTS_DEFAULT = 49900;
const CHURCH_OPERATIONS_CURRENCY_DEFAULT = "ZAR";
const ANCHOR_CHURCH_TRIAL_MONTHS = 6;
// The owner can give a church free months (3 or 6 in the portal; 1–12 accepted). The older Anchor flag still means six.
function resolveFreeTrialMonths(body) {
  const months = Math.trunc(Number(body?.freeTrialMonths));
  if (Number.isFinite(months) && months >= 1 && months <= 12) return months;
  return body?.grantAnchorChurchTrial === true ? ANCHOR_CHURCH_TRIAL_MONTHS : null;
}
function freeTrialLabel(months) {
  const words = { 1: "one month", 2: "two months", 3: "three months", 6: "six months", 12: "twelve months" };
  return `${words[months] || `${months} months`} free`;
}

function memberCapacityResponse(res, err) {
  return res.status(Number(err?.statusCode || 402)).json({
    error: err?.message || "This church has reached its member limit.",
    code: "MEMBER_LIMIT_REACHED",
    memberCapacity: err?.memberCapacity || null,
  });
}
const PLATFORM_FEE_TIER_INPUT_ALIASES = new Map([
  ["STARTER", "STARTER"],
  ["GROWTH", "GROWTH"],
  ["CHURCH_PLUS", "CHURCH_PLUS"],
  ["CHURCHPLUS", "CHURCH_PLUS"],
  ["CHURCH_PLUS_PLAN", "CHURCH_PLUS"],
  ["GROWTH_PLUS", "CHURCH_PLUS"],
  ["ENTERPRISE", "ENTERPRISE"],
]);
const MESSAGING_TIER_INPUT_ALIASES = new Map([
  ["STARTER", "STARTER"],
  ["GROWTH", "GROWTH"],
  ["CHURCH_PLUS", "CHURCH_PLUS"],
  ["CHURCHPLUS", "CHURCH_PLUS"],
  ["CHURCH_PLUS_PLAN", "CHURCH_PLUS"],
  ["ENTERPRISE", "ENTERPRISE"],
]);
const PI_NOTE_TYPE_TEXT_SQL =
  "nullif((regexp_match(coalesce(pi.notes, ''), '\"type\"\\s*:\\s*\"([A-Za-z_]+)\"'))[1], '')";
const PI_SOURCE_TEXT_SQL = `coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), ${PI_NOTE_TYPE_TEXT_SQL}, 'DIRECT_APP')`;
const PI_DIRECT_SOURCE_TEXT_SQL = `coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'noteType', ''), 'DIRECT_APP')`;
const TX_BASE_STATUS_EXPR =
  "coalesce(pi.status, case when t.provider in ('payfast','simulated','manual') then 'PAID' when t.provider is null then 'PAID' else t.provider end)";
const TX_REFUND_JSON_SQL =
  "(case when coalesce(pi.metadata, '{}'::jsonb) ? 'refund' then coalesce(pi.metadata, '{}'::jsonb)->'refund' else coalesce(pi.metadata, '{}'::jsonb)->'eventTicketRefund' end)";
const TX_STATUS_EXPR =
  `upper(case
    when ${TX_REFUND_JSON_SQL} ? 'requestedAt' then
      case
        when lower(coalesce(${TX_REFUND_JSON_SQL}->>'ok', '')) = 'false' then 'REFUND_FAILED'
        when upper(coalesce(${TX_REFUND_JSON_SQL}->>'status', '')) in ('SUCCESS','SUCCESSFUL','PROCESSED','COMPLETED','COMPLETE','REFUNDED') then 'REFUNDED'
        else ${TX_BASE_STATUS_EXPR}
      end
    else ${TX_BASE_STATUS_EXPR}
  end)`;
const NON_TICKET_INTENT_SQL = `upper(${PI_SOURCE_TEXT_SQL}) <> 'EVENT_TICKET'`;
const TX_FUND_CODE_DISPLAY_SQL = `case when upper(${PI_SOURCE_TEXT_SQL}) = 'EVENT_TICKET' then 'tickets' else f.code end`;
const TX_FUND_NAME_DISPLAY_SQL = `case when upper(${PI_SOURCE_TEXT_SQL}) = 'EVENT_TICKET' then 'Tickets' else f.name end`;
const allowedOnboardingMimeTypes = new Set([
  "application/pdf",
  "image/jpeg",
  "image/png",
  "image/webp",
]);
const ONBOARDING_LAUNCH_FUNDS = [
  { code: "general", name: "General Offering" },
  { code: "tithe", name: "Tithe" },
  { code: "building", name: "Building fund" },
  { code: "missions", name: "Missions" },
  { code: "welfare", name: "Welfare" },
];
const ONBOARDING_CHURCH_SIZE_CATEGORIES = new Map([
  ["0_99", "0-99 people (including children)"],
  ["100_499", "100-499 people"],
  ["500_PLUS", "500+ people"],
]);

function parsePlatformFeeTierInput(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/[\s-]+/g, "_")
    .replace(/\+/g, "_PLUS");
  return PLATFORM_FEE_TIER_INPUT_ALIASES.get(key) || null;
}

function parseMessagingTierInput(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/[\s-]+/g, "_")
    .replace(/\+/g, "_PLUS");
  return MESSAGING_TIER_INPUT_ALIASES.get(key) || null;
}

function normalizeOnboardingChurchSizeCategory(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase()
    .replace(/\+/g, "_PLUS")
    .replace(/[\s-]+/g, "_");
  if (key === "0_99" || key === "0_TO_99" || key === "STARTER") return "0_99";
  if (key === "100_499" || key === "100_TO_499" || key === "GROWTH") return "100_499";
  if (key === "500_PLUS" || key === "CHURCH_PLUS" || key === "CHURCHPLUS") return "500_PLUS";
  return "";
}

function onboardingChurchSizeCategoryLabel(value) {
  const category = normalizeOnboardingChurchSizeCategory(value);
  return ONBOARDING_CHURCH_SIZE_CATEGORIES.get(category) || "";
}

function normalizeOnboardingSubscriptionPlanCode(value) {
  const key = String(value || "").trim().toUpperCase();
  if (key === "STARTER" || key === "STARTER_FREE" || key === "FREE") return "STARTER_FREE";
  if (key === "ANNUAL" || key === "YEARLY" || key === "GROWTH_ANNUAL") return "GROWTH_ANNUAL";
  if (key === "CHURCH_PLUS_ANNUAL" || key === "CHURCHPLUS_ANNUAL") return "CHURCH_PLUS_ANNUAL";
  if (key === "CHURCH_PLUS_MONTHLY" || key === "CHURCHPLUS_MONTHLY" || key === "CHURCH_PLUS") return "CHURCH_PLUS_MONTHLY";
  return "GROWTH_MONTHLY";
}

function onboardingSubscriptionPlanLabel(value) {
  const code = normalizeOnboardingSubscriptionPlanCode(value);
  if (code === "STARTER_FREE") return "Starter Free";
  if (code === "GROWTH_ANNUAL") return "Growth Annual trial, then R7,499/year";
  if (code === "CHURCH_PLUS_MONTHLY") return "Church+ trial, then R2,249/month";
  if (code === "CHURCH_PLUS_ANNUAL") return "Church+ trial, then R22,499/year";
  return "Growth trial, then R749/month";
}

function platformTierForOnboardingChurchSizeCategory(value) {
  const category = normalizeOnboardingChurchSizeCategory(value);
  if (category === "0_99") return "STARTER";
  if (category === "100_499") return "GROWTH";
  if (category === "500_PLUS") return "CHURCH_PLUS";
  return "";
}

function parseNullableIntInput(value) {
  if (value === null || typeof value === "undefined" || String(value).trim() === "") return null;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return null;
  return Math.max(0, Math.trunc(parsed));
}
const ONBOARDING_LAUNCH_FUND_CODES = new Set(ONBOARDING_LAUNCH_FUNDS.map((fund) => fund.code));
const superAuthRateWindowMs = 15 * 60 * 1000;
const superLoginRateMax = 10;
const superRecoveryRateMax = 5;

function createRouteRateLimiter({ windowMs, max, keyPrefix }) {
  const buckets = new Map();
  return (req, res, next) => {
    const now = Date.now();
    const identity = `${keyPrefix}:${String(req.ip || req.socket?.remoteAddress || "unknown")}`;
    let bucket = buckets.get(identity);
    if (!bucket || bucket.resetAt <= now) {
      bucket = { count: 0, resetAt: now + windowMs };
    }
    bucket.count += 1;
    buckets.set(identity, bucket);
    if (bucket.count > max) {
      const retryAfter = Math.max(1, Math.ceil((bucket.resetAt - now) / 1000));
      res.setHeader("Retry-After", String(retryAfter));
      return res.status(429).json({ error: "Too many requests" });
    }
    return next();
  };
}

const superLoginRateLimiter = createRouteRateLimiter({
  windowMs: superAuthRateWindowMs,
  max: superLoginRateMax,
  keyPrefix: "super-login",
});

const superRecoveryRateLimiter = createRouteRateLimiter({
  windowMs: superAuthRateWindowMs,
  max: superRecoveryRateMax,
  keyPrefix: "super-recovery",
});
const requireSuperOwner = requireSuperRole("OWNER");
// Support looks up one church or one person at a time: giving, people and payout lists need a church (or a search of
// at least 4 characters) for the Support role. Whole-platform lists and exports stay with the owner (church data walls
// check; founder 2026-11-03: 'fix popia nd support role').
const isSupportRole = (req) => String(req.superAdmin?.superRole || "").toUpperCase() === "SUPPORT";
const supportFocus = (...keys) => (req, res, next) => {
  if (!isSupportRole(req)) return next();
  const focused = keys.some((k) => { const v = String(req.query?.[k] || "").trim(); return k === "churchId" ? Boolean(v) : v.length >= (k === "churchSearch" ? 3 : 4); }); // a church name can be 3 letters
  return focused ? next() : res.status(403).json({ error: "Support opens one church or one person at a time. Pick a church or search for at least 4 characters.", code: "SUPPORT_FOCUS" });
};
// money actions a staff member may take within the limit the owner set (src/approvals.js, batch 3 2026-10-09)
const requireMoneyApprover = requireSuperRole("OWNER", "STANDBY", "ACCOUNTANT", "HR");

function applyPlatformTierPortalRules(settings, platformFeeTier) {
  const nextSettings = settings && typeof settings === "object" && !Array.isArray(settings) ? { ...settings } : {};
  if (!platformTierSupportsChurchLife(platformFeeTier)) {
    nextSettings.churchLifeEnabled = false;
  }
  if (!platformTierSupportsPayroll(platformFeeTier)) {
    nextSettings.payrollEnabled = false;
  }
  return nextSettings;
}

function superAdminRole(req) {
  return normalizeSuperRole(req?.superAdmin?.superRole);
}

function superAdminEmail(req) {
  return normalizeEmail(req?.superAdmin?.email) || "super-admin";
}

async function recordSuperAudit(req, { action, targetType = null, targetId = null, churchId = null, metadata = {} } = {}) {
  const normalizedAction = normalize(action);
  if (!normalizedAction) return;
  try {
    const safeMetadata = metadata && typeof metadata === "object" && !Array.isArray(metadata) ? metadata : {};
    await db.none(
      `
      insert into super_audit_logs (
        actor_email,
        actor_role,
        action,
        target_type,
        target_id,
        church_id,
        metadata,
        ip_address,
        user_agent
      )
      values ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)
      `,
      [
        superAdminEmail(req),
        superAdminRole(req),
        normalizedAction,
        targetType ? normalize(targetType) : null,
        targetId ? normalize(targetId) : null,
        churchId && isUuid(String(churchId)) ? String(churchId) : null,
        JSON.stringify(safeMetadata),
        normalize(req?.ip || req?.socket?.remoteAddress),
        normalize(req?.headers?.["user-agent"]).slice(0, 500) || null,
      ]
    );
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") {
      console.error("[super/audit] write error", err?.message || err, err?.stack);
    }
  }
}

function parseDate(value, endOfDay = false) {
  if (!value) return null;
  const suffix = endOfDay ? "T23:59:59.999Z" : "T00:00:00.000Z";
  const parsed = new Date(`${value}${suffix}`);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function normalize(value) {
  return String(value || "").trim();
}

function normalizeEmail(value) {
  const email = normalize(value).toLowerCase();
  if (!email) return "";
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ? email : "";
}

function isMissingSuperAdminCredentialTable(err) {
  const code = String(err?.code || "").trim();
  if (code === "42P01") return true;
  const message = String(err?.message || "").toLowerCase();
  return message.includes("super_admin_credentials") && message.includes("does not exist");
}

function normalizePublicWebBaseUrl() {
  const fallback = process.env.PUBLIC_BASE_URL || "https://api.churpay.com";
  return String(process.env.PUBLIC_WEB_BASE_URL || fallback)
    .trim()
    .replace(/\/+$/, "");
}

// The credential a reset link belongs to: the owner's (as before), or a sales rep's found by the link's token.
async function loadResetRowForToken(token) {
  const config = await getResolvedSuperAdminConfig();
  const ownerEmail = normalizeEmail(config?.email);
  const owner = ownerEmail ? await loadSuperAdminCredentialResetRow(ownerEmail) : null;
  if (owner?.resetTokenHash && verificationTokenMatches(String(token || ""), owner.resetTokenHash)) return owner;
  const hash = hashVerificationValue(String(token || "").trim());
  const sales = await db.oneOrNone(
    `select lower(c.email) as email, c.password_hash as "passwordHash", c.super_role as "superRole",
            c.reset_token_hash as "resetTokenHash", c.reset_code_hash as "resetCodeHash",
            c.reset_expires_at as "resetExpiresAt", c.reset_used_at as "resetUsedAt"
     from super_admin_credentials c join sales_reps r on lower(r.email) = lower(c.email)
     where c.reset_token_hash = $1 and c.super_role = 'SALES' and r.active = true limit 1`,
    [hash]
  ).catch(() => null);
  return sales || owner;
}

async function loadSuperAdminCredentialResetRow(email) {
  const normalizedEmail = normalizeEmail(email);
  if (!normalizedEmail) return null;
  try {
    return await db.oneOrNone(
      `
      select
        lower(email) as email,
        password_hash as "passwordHash",
        coalesce(super_role, 'OWNER') as "superRole",
        reset_token_hash as "resetTokenHash",
        reset_code_hash as "resetCodeHash",
        reset_expires_at as "resetExpiresAt",
        reset_used_at as "resetUsedAt"
      from super_admin_credentials
      where lower(email) = $1
      limit 1
      `,
      [normalizedEmail]
    );
  } catch (err) {
    if (err?.code === "42703") {
      return await db.oneOrNone(
        `
        select
          lower(email) as email,
          password_hash as "passwordHash",
          'OWNER' as "superRole",
          reset_token_hash as "resetTokenHash",
          reset_code_hash as "resetCodeHash",
          reset_expires_at as "resetExpiresAt",
          reset_used_at as "resetUsedAt"
        from super_admin_credentials
        where lower(email) = $1
        limit 1
        `,
        [normalizedEmail]
      );
    }
    if (isMissingSuperAdminCredentialTable(err)) return null;
    throw err;
  }
}

async function ensureStoredSuperAdminCredential(config) {
  const normalizedEmail = normalizeEmail(config?.email);
  if (!normalizedEmail) {
    throw new Error("Super admin account needs an email address before password recovery can be used.");
  }

  const existing = await loadSuperAdminCredentialResetRow(normalizedEmail);
  if (existing?.passwordHash) {
    return { email: normalizedEmail, passwordHash: existing.passwordHash };
  }

  const fallbackHash = String(config?.passwordHash || "").trim();
  if (fallbackHash) {
    await persistSuperAdminPasswordHash(normalizedEmail, fallbackHash);
    return { email: normalizedEmail, passwordHash: fallbackHash };
  }

  const fallbackPassword = String(config?.password || "").trim();
  if (!fallbackPassword) {
    throw new Error("Super admin password hash is not configured yet.");
  }

  const migratedHash = await bcrypt.hash(fallbackPassword, 10);
  await persistSuperAdminPasswordHash(normalizedEmail, migratedHash);
  return { email: normalizedEmail, passwordHash: migratedHash };
}

function normalizePhone(value) {
  const phone = normalize(value).replace(/\s+/g, "");
  if (!phone) return "";
  return /^[+\d][\d-]{6,20}$/.test(phone) ? phone : "";
}

function isTwoFactorDeliveryFailure(err) {
  const message = String(err?.message || "").toLowerCase();
  if (!message) return false;
  return (
    message.includes("resend email failed") ||
    message.includes("webhook email failed") ||
    message.includes("email delivery") ||
    message.includes("resend_api_key is missing") ||
    message.includes("email_webhook_url is missing")
  );
}

function twoFactorDeliveryErrorPayload(err) {
  const payload = {
    error: "Super admin sign-in two-factor delivery is temporarily unavailable. Please contact support.",
    code: "TWO_FACTOR_DELIVERY_FAILED",
  };
  if (process.env.NODE_ENV !== "production") {
    payload.detail = err?.message || String(err);
  }
  return payload;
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

function normalizeLaunchFunds(value) {
  const rawList = Array.isArray(value)
    ? value
    : typeof value === "string"
      ? value.split(",")
      : [];
  const selected = new Set(["general", "tithe"]);
  for (const item of rawList) {
    const code = normalize(item).toLowerCase();
    if (ONBOARDING_LAUNCH_FUND_CODES.has(code)) selected.add(code);
  }
  return Array.from(selected);
}

async function ensureLaunchFunds(t, churchId, launchFunds) {
  const selected = new Set(normalizeLaunchFunds(launchFunds));
  for (const fund of ONBOARDING_LAUNCH_FUNDS.filter((item) => selected.has(item.code))) {
    await t.none(
      `insert into funds (church_id, code, name, active)
       values ($1, $2, $3, true)
       on conflict (church_id, code)
       do update set
         active = true,
         name = case
           when nullif(trim(coalesce(funds.name, '')), '') is null
             or lower(trim(coalesce(funds.name, ''))) in ('general giving', 'general')
           then excluded.name
           else funds.name
         end`,
      [churchId, fund.code, fund.name]
    );
  }
}

function onboardingLogoDataUrl(documentBuffer, mime) {
  if (!documentBuffer || !mime || !String(mime).startsWith("image/")) return "";
  const buffer = Buffer.isBuffer(documentBuffer) ? documentBuffer : Buffer.from(documentBuffer);
  if (!buffer.length) return "";
  return `data:${mime};base64,${buffer.toString("base64")}`;
}

function decodeBase64Strict(value) {
  const base64 = normalize(value).replace(/\s+/g, "");
  if (!base64) return { buffer: null };
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(base64) || base64.length % 4 === 1) {
    return { error: "Invalid document encoding" };
  }
  const firstPad = base64.indexOf("=");
  if (firstPad !== -1 && !/^=+$/.test(base64.slice(firstPad))) {
    return { error: "Invalid document encoding" };
  }
  const buffer = Buffer.from(base64, "base64");
  if (buffer.toString("base64").replace(/=+$/, "") !== base64.replace(/=+$/, "")) {
    return { error: "Invalid document encoding" };
  }
  return { buffer };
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

  const decoded = decodeBase64Strict(base64);
  if (decoded.error) return decoded;
  const buffer = decoded.buffer;
  if (!buffer?.length) return null;
  if (buffer.length > MAX_ONBOARDING_DOC_BYTES) {
    return { error: `Document must be ${Math.round(MAX_ONBOARDING_DOC_BYTES / (1024 * 1024))}MB or smaller` };
  }
  if (!allowedOnboardingMimeTypes.has(mime)) {
    return { error: "Document must be PDF, JPEG, PNG, or WEBP" };
  }
  return {
    buffer,
    mime,
    filename: sanitizeFilename(filename || fallbackName) || fallbackName,
  };
}

function normalizeDateOfBirth(value) {
  if (value === null) return null;
  const raw = normalize(value);
  if (!raw) return null;

  let year = "";
  let month = "";
  let day = "";
  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) {
    [year, month, day] = raw.split("-");
  } else if (/^\d{2}[-/]\d{2}[-/]\d{4}$/.test(raw)) {
    const [d, m, y] = raw.split(/[-/]/);
    year = y;
    month = m;
    day = d;
  } else {
    return null;
  }

  const y = Number.parseInt(year, 10);
  const m = Number.parseInt(month, 10);
  const d = Number.parseInt(day, 10);
  if (!Number.isInteger(y) || !Number.isInteger(m) || !Number.isInteger(d)) return null;
  if (y < 1900 || m < 1 || m > 12 || d < 1 || d > 31) return null;

  const parsed = new Date(Date.UTC(y, m - 1, d));
  if (parsed.getUTCFullYear() !== y || parsed.getUTCMonth() !== m - 1 || parsed.getUTCDate() !== d) return null;

  const today = new Date();
  const todayUtc = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate()));
  if (parsed > todayUtc) return null;

  return `${String(y).padStart(4, "0")}-${String(m).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
}

function isTruthy(value) {
  const normalized = String(value || "").trim().toLowerCase();
  return ["1", "true", "yes", "on"].includes(normalized);
}

function isUuid(value) {
  const text = normalize(value);
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(text);
}

function csvEscape(value) {
  if (value === null || typeof value === "undefined") return "";
  const text = String(value);
  if (/[",\n]/.test(text)) return `"${text.replace(/"/g, '""')}"`;
  return text;
}

function normalizeWebBaseUrl() {
  const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL || "https://churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function normalizeApiBaseUrl() {
  const base = String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function adminPortalUrl() {
  return `${normalizeApiBaseUrl()}/admin/`;
}

function formatTimestamp(value) {
  if (!value) return "";
  try {
    const d = new Date(value);
    return Number.isNaN(d.getTime()) ? "" : d.toISOString();
  } catch (_err) {
    return "";
  }
}

const JOB_STATUS = new Set(["DRAFT", "PUBLISHED", "CLOSED"]);
const JOB_EMPLOYMENT_TYPES = new Set(["FULL_TIME", "PART_TIME", "CONTRACT", "INTERNSHIP", "VOLUNTEER"]);
const DEMO_BOOKING_STATUS_VALUES = new Set(["BOOKED", "CONFIRMED", "CANCELED"]);
const GOOGLE_ANALYTICS_SCOPE = "https://www.googleapis.com/auth/analytics.readonly";
const GOOGLE_ANALYTICS_TOKEN_AUDIENCE = "https://oauth2.googleapis.com/token";
const GOOGLE_ANALYTICS_DATA_API_BASE = "https://analyticsdata.googleapis.com/v1beta";
const DEFAULT_ANALYTICS_DAYS = 30;

const gaAccessTokenCache = {
  accessToken: "",
  expiresAt: 0,
  cacheKey: "",
};

function normalizeJobStatus(value, fallback = "DRAFT") {
  const status = normalize(value).toUpperCase();
  if (JOB_STATUS.has(status)) return status;
  return fallback;
}

function normalizeEmploymentType(value, fallback = "FULL_TIME") {
  const type = normalize(value).toUpperCase();
  if (JOB_EMPLOYMENT_TYPES.has(type)) return type;
  return fallback;
}

function normalizeDemoBookingStatus(value, fallback = "BOOKED") {
  const raw = normalize(value).toUpperCase();
  if (!raw) return fallback;
  const status = raw === "CANCELLED" ? "CANCELED" : raw;
  if (DEMO_BOOKING_STATUS_VALUES.has(status)) return status;
  return fallback;
}

function parseDateTime(value) {
  const text = normalize(value);
  if (!text) return null;
  const parsed = new Date(text);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function toBase64Url(bufferOrText) {
  const raw =
    typeof bufferOrText === "string"
      ? Buffer.from(bufferOrText, "utf8")
      : Buffer.isBuffer(bufferOrText)
      ? bufferOrText
      : Buffer.from(String(bufferOrText || ""), "utf8");
  return raw
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function normalizeAnalyticsPropertyId(value) {
  const raw = normalize(value).replace(/^properties\//i, "");
  return /^\d+$/.test(raw) ? raw : "";
}

function parseAnalyticsServiceAccountJson(rawValue) {
  const raw = normalize(rawValue);
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch (_err) {
    try {
      const decoded = Buffer.from(raw, "base64").toString("utf8");
      return JSON.parse(decoded);
    } catch (_decodeErr) {
      return null;
    }
  }
}

function resolveGoogleAnalyticsServiceAccount() {
  const fromInline = parseAnalyticsServiceAccountJson(process.env.GOOGLE_ANALYTICS_SERVICE_ACCOUNT_JSON);
  const fromBase64 = fromInline
    ? null
    : parseAnalyticsServiceAccountJson(process.env.GOOGLE_ANALYTICS_SERVICE_ACCOUNT_BASE64);
  const resolved = fromInline || fromBase64 || {};

  const clientEmail = normalizeEmail(
    resolved.client_email ||
      process.env.GOOGLE_ANALYTICS_SERVICE_ACCOUNT_EMAIL ||
      process.env.GA_SERVICE_ACCOUNT_EMAIL
  );

  let privateKey = normalize(
    resolved.private_key ||
      process.env.GOOGLE_ANALYTICS_SERVICE_ACCOUNT_PRIVATE_KEY ||
      process.env.GA_SERVICE_ACCOUNT_PRIVATE_KEY
  );
  if (privateKey.includes("\\n")) privateKey = privateKey.replace(/\\n/g, "\n");

  if (!clientEmail || !privateKey) return null;
  return { clientEmail, privateKey };
}

function resolveGoogleAnalyticsConfig() {
  const propertyId = normalizeAnalyticsPropertyId(
    process.env.GOOGLE_ANALYTICS_PROPERTY_ID || process.env.GA4_PROPERTY_ID || ""
  );
  const measurementId = normalize(
    process.env.GOOGLE_ANALYTICS_MEASUREMENT_ID ||
      process.env.GA_MEASUREMENT_ID ||
      process.env.VITE_GA_MEASUREMENT_ID
  );
  const serviceAccount = resolveGoogleAnalyticsServiceAccount();

  return {
    propertyId,
    measurementId,
    serviceAccount,
    configured: !!(propertyId && serviceAccount?.clientEmail && serviceAccount?.privateKey),
  };
}

async function getGoogleAnalyticsAccessToken(config) {
  const serviceAccount = config?.serviceAccount;
  const propertyId = normalizeAnalyticsPropertyId(config?.propertyId);
  if (!serviceAccount?.clientEmail || !serviceAccount?.privateKey || !propertyId) {
    throw new Error("Google Analytics is not configured for server-side reporting.");
  }

  const cacheKey = `${propertyId}:${serviceAccount.clientEmail}`;
  const nowEpoch = Math.floor(Date.now() / 1000);
  if (
    gaAccessTokenCache.accessToken &&
    gaAccessTokenCache.cacheKey === cacheKey &&
    gaAccessTokenCache.expiresAt - 60 > nowEpoch
  ) {
    return gaAccessTokenCache.accessToken;
  }

  const jwtHeader = toBase64Url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const jwtPayload = toBase64Url(
    JSON.stringify({
      iss: serviceAccount.clientEmail,
      scope: GOOGLE_ANALYTICS_SCOPE,
      aud: GOOGLE_ANALYTICS_TOKEN_AUDIENCE,
      iat: nowEpoch,
      exp: nowEpoch + 3500,
    })
  );
  const unsignedJwt = `${jwtHeader}.${jwtPayload}`;
  const signer = crypto.createSign("RSA-SHA256");
  signer.update(unsignedJwt);
  signer.end();
  const signature = signer.sign(serviceAccount.privateKey);
  const assertion = `${unsignedJwt}.${toBase64Url(signature)}`;

  const tokenResponse = await fetch(GOOGLE_ANALYTICS_TOKEN_AUDIENCE, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
      assertion,
    }).toString(),
    signal: AbortSignal.timeout(10000),
  });

  const tokenJson = await tokenResponse.json().catch(() => ({}));
  if (!tokenResponse.ok) {
    const message =
      normalize(tokenJson?.error_description) ||
      normalize(tokenJson?.error) ||
      `Google token request failed (HTTP ${tokenResponse.status})`;
    throw new Error(message);
  }

  const accessToken = normalize(tokenJson?.access_token);
  if (!accessToken) {
    throw new Error("Google token response did not include an access token.");
  }

  const expiresIn = Math.max(60, Number(tokenJson?.expires_in || 3600));
  gaAccessTokenCache.accessToken = accessToken;
  gaAccessTokenCache.cacheKey = cacheKey;
  gaAccessTokenCache.expiresAt = nowEpoch + expiresIn;
  return accessToken;
}

function parseGoogleAnalyticsMetric(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function normalizeGaDate(value) {
  const text = normalize(value);
  if (!/^\d{8}$/.test(text)) return text || "";
  return `${text.slice(0, 4)}-${text.slice(4, 6)}-${text.slice(6, 8)}`;
}

async function runGoogleAnalyticsReport({ accessToken, propertyId, requestBody }) {
  const id = normalizeAnalyticsPropertyId(propertyId);
  if (!id) throw new Error("Missing Google Analytics property ID.");
  const response = await fetch(`${GOOGLE_ANALYTICS_DATA_API_BASE}/properties/${id}:runReport`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${accessToken}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(requestBody || {}),
    signal: AbortSignal.timeout(10000),
  });

  const payload = await response.json().catch(() => ({}));
  if (!response.ok) {
    const message =
      normalize(payload?.error?.message) || `Google Analytics report failed (HTTP ${response.status})`;
    throw new Error(message);
  }
  return payload || {};
}

function gaRealtimeUrl(propertyId) {
  const id = normalizeAnalyticsPropertyId(propertyId);
  return id ? `https://analytics.google.com/analytics/web/#/p${id}/reports/realtime` : "https://analytics.google.com/";
}

function gaReportsUrl(propertyId) {
  const id = normalizeAnalyticsPropertyId(propertyId);
  return id ? `https://analytics.google.com/analytics/web/#/p${id}/reports` : "https://analytics.google.com/";
}

// Google's figures take ~2.7 s to fetch and move slowly: keep them 10 minutes per range in this worker (founder
// 2026-11-12: "why pages in portals take long to load"). A failed read is kept only a minute, so a fix shows soon.
const GA_OVERVIEW_TTL_MS = 10 * 60 * 1000;
const GA_OVERVIEW_FAIL_TTL_MS = 60 * 1000;
const gaOverviewCache = new Map();
async function loadGoogleAnalyticsOverview(days = DEFAULT_ANALYTICS_DAYS) {
  const key = String(Math.min(Math.max(Number(days || DEFAULT_ANALYTICS_DAYS), 7), 90));
  const hit = gaOverviewCache.get(key);
  if (hit && hit.until > Date.now()) return hit.value;
  const value = await loadGoogleAnalyticsOverviewFresh(days);
  const failed = !value || value.error || value.configured === false;
  gaOverviewCache.set(key, { value, until: Date.now() + (failed ? GA_OVERVIEW_FAIL_TTL_MS : GA_OVERVIEW_TTL_MS) });
  return value;
}

async function loadGoogleAnalyticsOverviewFresh(days = DEFAULT_ANALYTICS_DAYS) {
  const safeDays = Math.min(Math.max(Number(days || DEFAULT_ANALYTICS_DAYS), 7), 90);
  const config = resolveGoogleAnalyticsConfig();

  const base = {
    configured: !!config.configured,
    propertyId: config.propertyId || null,
    measurementId: config.measurementId || null,
    summary: {
      sessions: 0,
      activeUsers: 0,
      newUsers: 0,
      pageViews: 0,
    },
    trend: [],
    topPages: [],
    channels: [],
    devices: [],
    cities: [],
    engagement: null,
    links: {
      realtimeUrl: gaRealtimeUrl(config.propertyId),
      reportsUrl: gaReportsUrl(config.propertyId),
    },
    lastRefreshedAt: new Date().toISOString(),
    error: null,
  };

  if (!config.configured) {
    base.error =
      "Google Analytics Data API is not configured. Set GOOGLE_ANALYTICS_PROPERTY_ID and service-account credentials.";
    return base;
  }

  try {
    const accessToken = await getGoogleAnalyticsAccessToken(config);
    const dateRange = [{ startDate: `${safeDays - 1}daysAgo`, endDate: "today" }];

    const [trendReport, topPagesReport] = await Promise.all([
      runGoogleAnalyticsReport({
        accessToken,
        propertyId: config.propertyId,
        requestBody: {
          dateRanges: dateRange,
          dimensions: [{ name: "date" }],
          metrics: [{ name: "sessions" }, { name: "activeUsers" }, { name: "newUsers" }, { name: "screenPageViews" }],
          orderBys: [{ dimension: { dimensionName: "date" } }],
          keepEmptyRows: true,
        },
      }),
      runGoogleAnalyticsReport({
        accessToken,
        propertyId: config.propertyId,
        requestBody: {
          dateRanges: dateRange,
          dimensions: [{ name: "pagePath" }],
          metrics: [{ name: "screenPageViews" }, { name: "activeUsers" }, { name: "sessions" }],
          orderBys: [{ metric: { metricName: "screenPageViews" }, desc: true }],
          limit: 8,
        },
      }),
    ]);

    // The Website page's charts (founder 2026-09-29: "google analytics is not visual enough"): where visitors come
    // from, on what, from which city, and how long they stay. Each is optional; one failing leaves the rest.
    const extra = (requestBody) => runGoogleAnalyticsReport({ accessToken, propertyId: config.propertyId, requestBody }).catch(() => null);
    // the same days just before, so each figure can say how it moved (founder 2026-12-10: "do the same website")
    const previousRange = [{ startDate: `${safeDays * 2 - 1}daysAgo`, endDate: `${safeDays}daysAgo` }];
    const [channelsReport, devicesReport, citiesReport, engagementReport, previousReport] = await Promise.all([
      extra({ dateRanges: dateRange, dimensions: [{ name: "sessionDefaultChannelGroup" }], metrics: [{ name: "sessions" }, { name: "activeUsers" }], orderBys: [{ metric: { metricName: "sessions" }, desc: true }], limit: 8 }),
      extra({ dateRanges: dateRange, dimensions: [{ name: "deviceCategory" }], metrics: [{ name: "activeUsers" }], orderBys: [{ metric: { metricName: "activeUsers" }, desc: true }] }),
      extra({ dateRanges: dateRange, dimensions: [{ name: "city" }, { name: "region" }], metrics: [{ name: "activeUsers" }], orderBys: [{ metric: { metricName: "activeUsers" }, desc: true }], limit: 10 }),
      extra({ dateRanges: dateRange, metrics: [{ name: "averageSessionDuration" }, { name: "engagementRate" }, { name: "screenPageViewsPerSession" }] }),
      extra({ dateRanges: previousRange, dimensions: [{ name: "date" }], metrics: [{ name: "sessions" }, { name: "activeUsers" }, { name: "newUsers" }, { name: "screenPageViews" }] }),
    ]);
    const rowsOf = (report, map) => (Array.isArray(report?.rows) ? report.rows.map(map) : []);
    const channels = rowsOf(channelsReport, (row) => ({ channel: normalize(row?.dimensionValues?.[0]?.value) || "Unassigned", sessions: parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value), activeUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[1]?.value) }));
    const devices = rowsOf(devicesReport, (row) => ({ device: normalize(row?.dimensionValues?.[0]?.value) || "other", activeUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value) }));
    const cities = rowsOf(citiesReport, (row) => ({ city: normalize(row?.dimensionValues?.[0]?.value) || "(not set)", region: normalize(row?.dimensionValues?.[1]?.value) || null, activeUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value) }));
    const eng = engagementReport?.rows?.[0]?.metricValues || null;
    const engagement = eng ? { averageSessionSeconds: Number(eng[0]?.value || 0), engagementRate: Number(eng[1]?.value || 0), pagesPerSession: Number(eng[2]?.value || 0) } : null;

    const trend = Array.isArray(trendReport?.rows)
      ? trendReport.rows.map((row) => ({
          date: normalizeGaDate(row?.dimensionValues?.[0]?.value),
          sessions: parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value),
          activeUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[1]?.value),
          newUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[2]?.value),
          pageViews: parseGoogleAnalyticsMetric(row?.metricValues?.[3]?.value),
        }))
      : [];

    const summary = trend.reduce(
      (acc, row) => {
        acc.sessions += row.sessions;
        acc.activeUsers += row.activeUsers;
        acc.newUsers += row.newUsers;
        acc.pageViews += row.pageViews;
        return acc;
      },
      { sessions: 0, activeUsers: 0, newUsers: 0, pageViews: 0 }
    );

    // summed day by day, as summary is, so the two compare like for like
    const previous = Array.isArray(previousReport?.rows)
      ? previousReport.rows.reduce((acc, row) => {
          acc.sessions += parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value);
          acc.activeUsers += parseGoogleAnalyticsMetric(row?.metricValues?.[1]?.value);
          acc.newUsers += parseGoogleAnalyticsMetric(row?.metricValues?.[2]?.value);
          acc.pageViews += parseGoogleAnalyticsMetric(row?.metricValues?.[3]?.value);
          return acc;
        }, { sessions: 0, activeUsers: 0, newUsers: 0, pageViews: 0 })
      : null;

    const topPages = Array.isArray(topPagesReport?.rows)
      ? topPagesReport.rows.map((row) => ({
          pagePath: normalize(row?.dimensionValues?.[0]?.value) || "/",
          pageViews: parseGoogleAnalyticsMetric(row?.metricValues?.[0]?.value),
          activeUsers: parseGoogleAnalyticsMetric(row?.metricValues?.[1]?.value),
          sessions: parseGoogleAnalyticsMetric(row?.metricValues?.[2]?.value),
        }))
      : [];

    return {
      ...base,
      summary,
      previous,
      trend,
      topPages,
      channels,
      devices,
      cities,
      engagement,
      lastRefreshedAt: new Date().toISOString(),
      error: null,
    };
  } catch (err) {
    return {
      ...base,
      error: normalize(err?.message) || "Unable to load Google Analytics data.",
      lastRefreshedAt: new Date().toISOString(),
    };
  }
}

async function loadInternalWebsiteAnalytics(days = DEFAULT_ANALYTICS_DAYS) {
  const safeDays = Math.min(Math.max(Number(days || DEFAULT_ANALYTICS_DAYS), 7), 90);
  const hasMessages = await hasTable("public_contact_messages").catch(() => false);
  const hasOnboarding = await hasTable("church_onboarding_requests").catch(() => false);
  const hasMembers = await hasTable("members").catch(() => false);
  const hasMemberAccountType = hasMembers ? await hasColumn("members", "account_type").catch(() => false) : false;

  const bookingsCte = hasMessages
    ? `
      bookings as (
        select
          created_at::date as day,
          count(*) filter (where source = 'book-demo')::int as demo_bookings,
          count(*) filter (where source = 'contact')::int as contact_messages
        from public_contact_messages
        where created_at >= current_date - ($1::int - 1) * interval '1 day'
        group by 1
      )
    `
    : `
      bookings as (
        select null::date as day, 0::int as demo_bookings, 0::int as contact_messages
        where false
      )
    `;

  const onboardingCte = hasOnboarding
    ? `
      trials as (
        select created_at::date as day, count(*)::int as trial_starts
        from church_onboarding_requests
        where created_at >= current_date - ($1::int - 1) * interval '1 day'
        group by 1
      )
    `
    : `
      trials as (
        select null::date as day, 0::int as trial_starts
        where false
      )
    `;

  const membersCte = hasMembers
    ? `
      new_members as (
        select created_at::date as day, count(*)::int as new_members
        from members
        where created_at >= current_date - ($1::int - 1) * interval '1 day'
          and lower(coalesce(role, '')) = 'member'
          ${hasMemberAccountType ? "and upper(coalesce(account_type, '')) not in ('DEVICE', 'OFFICE')" : ""}
        group by 1
      )
    `
    : `
      new_members as (
        select null::date as day, 0::int as new_members
        where false
      )
    `;

  const rows = await db.manyOrNone(
    `
    with
      days as (
        select
          generate_series(
            (current_date - ($1::int - 1) * interval '1 day')::date,
            current_date,
            interval '1 day'
          )::date as day
      ),
      ${bookingsCte},
      ${onboardingCte},
      ${membersCte}
    select
      to_char(days.day, 'YYYY-MM-DD') as date,
      coalesce(bookings.demo_bookings, 0)::int as "demoBookings",
      coalesce(bookings.contact_messages, 0)::int as "contactMessages",
      coalesce(trials.trial_starts, 0)::int as "trialStarts",
      coalesce(new_members.new_members, 0)::int as "newMembers"
    from days
    left join bookings on bookings.day = days.day
    left join trials on trials.day = days.day
    left join new_members on new_members.day = days.day
    order by days.day asc
    `,
    [safeDays]
  );

  const totals = rows.reduce(
    (acc, row) => {
      acc.demoBookings += Number(row?.demoBookings || 0);
      acc.contactMessages += Number(row?.contactMessages || 0);
      acc.trialStarts += Number(row?.trialStarts || 0);
      acc.newMembers += Number(row?.newMembers || 0);
      return acc;
    },
    {
      demoBookings: 0,
      contactMessages: 0,
      trialStarts: 0,
      newMembers: 0,
    }
  );

  return {
    days: safeDays,
    totals,
    daily: rows,
  };
}

function slugifyJobTitle(value) {
  const base = normalize(value)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 80);
  return base || "job";
}

function normalizeApplicationUrl(value) {
  const text = normalize(value);
  if (!text) return "";
  try {
    const parsed = new URL(text);
    if (!["http:", "https:"].includes(parsed.protocol)) return "";
    return parsed.toString();
  } catch (_err) {
    return "";
  }
}

async function ensureUniqueJobSlug(desiredSlug, excludeId = null) {
  let candidate = slugifyJobTitle(desiredSlug);
  let suffix = 2;

  // Keep bumping suffix until the slug is available (or belongs to the same row when editing).
  for (;;) {
    const existing = await db.oneOrNone(
      `select id from job_adverts where lower(slug) = lower($1) and ($2::uuid is null or id <> $2::uuid) limit 1`,
      [candidate, excludeId || null]
    );
    if (!existing) return candidate;
    candidate = `${slugifyJobTitle(desiredSlug)}-${suffix}`;
    suffix += 1;
  }
}

// "3 Oct 2026, 19:58" in church time, not an ISO stamp
function sastDateTime(value, withTime = true) {
  if (!value) return "";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric", ...(withTime ? { hour: "2-digit", minute: "2-digit", hour12: false } : {}) }).replace(/,(?=\s\d{2}:)/, ",");
}

// The church's own links: the app download with the church already chosen (the same link Admin › Church shows) and its
// giving page.
const churchAppLink = (joinCode) => (joinCode ? `https://churpay.com/app?church=${encodeURIComponent(joinCode)}` : "");
const churchGivingLink = (joinCode) => (joinCode ? `${normalizeApiBaseUrl()}/g/${encodeURIComponent(joinCode)}` : "");

// Approval email, rewritten 2026-10-03 (founder): no internal IDs or ISO stamps, the real Paystack state, and the
// members' app link to share. Exported so the owner can resend it (resendOnboardingApprovalEmail).
export async function sendOnboardingStatusEmailApproved({
  to,
  adminFullName,
  churchName,
  joinCode,
  subscriptionPlanCode,
  approvedAt,
  temporaryPassword,
  trialLabel,
  trialEndsAt,
  paystackConnected = null,
  requestId,
}) {
  const email = normalizeEmail(to);
  if (!email) return { ok: false, skipped: true };

  const portalUrl = adminPortalUrl();
  const appLink = churchAppLink(joinCode);
  const givingLink = churchGivingLink(joinCode);
  const notes = [
    temporaryPassword
      ? `Sign in with your email and this temporary password, then change it: ${temporaryPassword}`
      : "Sign in to the admin portal with the email and password you chose when you signed up.",
    appLink ? `Share your church's app link with your members on WhatsApp, in the notices or on Facebook. It opens the Churpay app download with ${churchName || "your church"} already chosen: ${appLink}` : null,
    paystackConnected === true
      ? "Your church is connected to Paystack: online gifts settle to the church's bank account."
      : paystackConnected === false
        ? "Online giving switches on once your Paystack connection is finished. We will let you know."
        : null,
    trialLabel ? `${trialLabel} is on. Nothing is due before ${trialEndsAt ? sastDateTime(trialEndsAt, false) : "the trial ends"}.` : null,
  ].filter(Boolean);
  const mail = buildBrandedInfoEmail({
    subject: `${churchName || "Your church"} is approved on Churpay`,
    recipientName: adminFullName || "there",
    headline: "Your church is approved",
    intro: `Good news: ${churchName || "your church"} is approved and ready to set up.`,
    statusPill: "APPROVED",
    details: [
      churchName ? ["Church", churchName] : null,
      joinCode ? ["Join code", joinCode] : null,
      subscriptionPlanCode ? ["Plan", onboardingSubscriptionPlanLabel(subscriptionPlanCode)] : null,
      trialLabel ? ["Trial", trialLabel] : null,
      trialEndsAt ? ["Trial ends", sastDateTime(trialEndsAt, false)] : null,
      paystackConnected === null ? null : ["Online giving", paystackConnected ? "Connected to Paystack" : "Being connected"],
      approvedAt ? ["Approved", sastDateTime(approvedAt)] : null,
      appLink ? ["App for members", appLink] : null,
      givingLink ? ["Giving page", givingLink] : null,
      ["Admin portal", portalUrl],
    ].filter(Boolean),
    notes,
    actionLabel: "Open the admin portal",
    actionUrl: portalUrl,
    webBaseUrl: normalizeWebBaseUrl(),
  });

  const delivery = await sendEmail({ to: email, ...mail });
  return { ok: true, delivery, portalUrl, appLink, requestId };
}

/** Send an approved church its approval email again, with what is true now (join code, Paystack, links). */
export async function resendOnboardingApprovalEmail(requestId) {
  const row = await db.oneOrNone(
    `select o.id, o.admin_email, o.admin_full_name, o.subscription_plan_code, o.verified_at, o.verification_status,
            c.id as church_id, c.name as church_name, c.join_code
       from church_onboarding_requests o join churches c on c.id = o.approved_church_id
      where o.id = $1`,
    [requestId]
  );
  if (!row) throw Object.assign(new Error("No approved church for this request."), { statusCode: 404 });
  const paystack = await getChurchPaystackStatus(row.church_id).catch(() => null);
  return sendOnboardingStatusEmailApproved({
    to: row.admin_email,
    adminFullName: row.admin_full_name,
    churchName: row.church_name,
    joinCode: row.join_code,
    subscriptionPlanCode: row.subscription_plan_code,
    approvedAt: row.verified_at,
    paystackConnected: paystack ? Boolean(paystack.connected) : null,
    requestId: row.id,
  });
}

async function sendOnboardingStatusEmailRejected({
  to,
  adminFullName,
  churchName,
  requestedJoinCode,
  requestId,
  rejectedAt,
  verificationNote,
}) {
  const email = normalizeEmail(to);
  if (!email) return { ok: false, skipped: true };

  const trackUrl = `${normalizeWebBaseUrl()}/onboarding?requestId=${encodeURIComponent(String(requestId || ""))}`;
  const mail = buildBrandedInfoEmail({
    subject: "Churpay onboarding needs attention",
    recipientName: adminFullName || "there",
    headline: "Onboarding Needs Attention",
    intro: `Your church onboarding for ${churchName || "your church"} was rejected.`,
    statusPill: "ACTION REQUIRED",
    accent: "#b45309",
    details: [
      churchName ? ["Church", churchName] : null,
      requestedJoinCode ? ["Requested join code", requestedJoinCode] : null,
      verificationNote ? ["Reason", verificationNote] : null,
      rejectedAt ? ["Reviewed at", formatTimestamp(rejectedAt)] : null,
      ["Track request", trackUrl],
    ].filter(Boolean),
    notes: [
      "Review the reason above, fix the issue, then submit a new onboarding request.",
      "If you believe this was a mistake, contact Churpay support with your request ID.",
    ].filter(Boolean),
    actionLabel: "Track Onboarding",
    actionUrl: trackUrl,
    webBaseUrl: normalizeWebBaseUrl(),
  });

  const delivery = await sendEmail({ to: email, ...mail });
  return { ok: true, delivery, trackUrl };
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

function normalizeChurchOperationsStatus(value) {
  const key = normalize(value).toUpperCase();
  if (CHURCH_OPERATIONS_STATUS_VALUES.has(key)) return key;
  return CHURCH_OPERATIONS_STATUS_DEFAULT;
}

function normalizeChurchOperationsSubscriptionRow(row) {
  const rawPrice = Number.parseInt(String(row?.priceCents ?? CHURCH_OPERATIONS_PRICE_CENTS_DEFAULT), 10);
  const priceCents =
    Number.isFinite(rawPrice) && rawPrice > 0 ? rawPrice : CHURCH_OPERATIONS_PRICE_CENTS_DEFAULT;
  const currency =
    normalize(row?.currency).toUpperCase() || CHURCH_OPERATIONS_CURRENCY_DEFAULT;
  const rawPlan = normalize(row?.plan) || CHURCH_OPERATIONS_PLAN_DEFAULT;
  const plan = rawPlan === "church_operations_monthly_499" ? CHURCH_OPERATIONS_PLAN_DEFAULT : rawPlan;
  const note = normalize(row?.note);

  return {
    status: normalizeChurchOperationsStatus(row?.status),
    plan,
    priceCents,
    currency,
    requestedAt: row?.requestedAt || null,
    startedAt: row?.startedAt || null,
    currentPeriodEnd: row?.currentPeriodEnd || null,
    graceEndsAt: row?.graceEndsAt || null,
    pastDueAt: row?.pastDueAt || null,
    renewalNextRetryAt: row?.renewalNextRetryAt || null,
    renewalLastRetryError: row?.renewalLastRetryError || null,
    cancelledAt: row?.cancelledAt || null,
    note: note || null,
    priceOverrideEndsAt: row?.priceOverrideEndsAt || null,
    priceOverrideCycleLimit: Number.isFinite(Number(row?.priceOverrideCycleLimit))
      ? Number(row.priceOverrideCycleLimit)
      : null,
    priceOverrideActive: !!row?.priceOverrideActive,
  };
}

function mapCanonicalSubscriptionStatusToOperations(status) {
  const key = normalize(status).toUpperCase();
  if (key === "ACTIVE") return "ACTIVE";
  if (key === "TRIALING") return "PENDING";
  if (key === "PAST_DUE") return "PAST_DUE";
  if (key === "GRACE") return "GRACE";
  if (key === "CANCELED") return "CANCELLED";
  return "INACTIVE";
}

function mapCanonicalPlanCodeToOperationsPlan(planCode) {
  const key = normalize(planCode).toUpperCase();
  if (key === "CHURCH_PLUS_ANNUAL") return "churpay_church_plus_annual_14999";
  if (key === "CHURCH_PLUS_MONTHLY") return "churpay_church_plus_monthly_1499";
  if (key === "GROWTH_ANNUAL") return "churpay_growth_annual_4999";
  return CHURCH_OPERATIONS_PLAN_DEFAULT;
}

function mapLegacyPlanToCanonicalCode(plan) {
  const key = normalize(plan).toLowerCase();
  if (key.includes("church_plus") || key.includes("church plus") || key.includes("church+")) {
    return key.includes("annual") ? "CHURCH_PLUS_ANNUAL" : "CHURCH_PLUS_MONTHLY";
  }
  if (key.includes("annual")) return "GROWTH_ANNUAL";
  return "GROWTH_MONTHLY";
}

function normalizeChurchOperationsSubscriptionFromCanonical(canonical, legacyFallback = null) {
  if (!canonical || typeof canonical !== "object") {
    return normalizeChurchOperationsSubscriptionRow(legacyFallback || null);
  }
  const planCode = normalize(canonical.planCode).toUpperCase() || "GROWTH_MONTHLY";
  const planCfg = churchSubscriptionPlanConfig(planCode);
  return normalizeChurchOperationsSubscriptionRow({
    status: mapCanonicalSubscriptionStatusToOperations(canonical.status),
    plan: mapCanonicalPlanCodeToOperationsPlan(planCode),
    priceCents: Number.isFinite(Number(canonical.priceCents)) ? Number(canonical.priceCents) : planCfg.priceCents,
    currency: normalize(canonical.currency).toUpperCase() || planCfg.currency,
    requestedAt: canonical.requestedAt || canonical.createdAt || null,
    startedAt: canonical.currentPeriodStart || canonical.trialStartsAt || null,
    currentPeriodEnd: canonical.currentPeriodEnd || canonical.trialEndsAt || null,
    graceEndsAt: canonical.graceEndsAt || null,
    pastDueAt: canonical.pastDueAt || null,
    renewalNextRetryAt: canonical.renewalNextRetryAt || null,
    renewalLastRetryError: canonical.renewalLastRetryError || null,
    cancelledAt: canonical.canceledAt || null,
    note: canonical.note || legacyFallback?.note || null,
    priceOverrideEndsAt: canonical.priceOverrideEndsAt || null,
    priceOverrideCycleLimit: canonical.priceOverrideCycleLimit || null,
    priceOverrideActive: !!canonical.priceOverrideActive,
  });
}

async function resolveSuperChurchOperationsSubscription(churchId, legacyFallback = null) {
  const id = normalize(churchId);
  if (!id) return normalizeChurchOperationsSubscriptionRow(legacyFallback || null);
  try {
    const canonical = await loadChurchSubscription(id);
    // canonical?.id is null for the synthetic auto-trial; use churchId as the presence check instead.
    if (canonical?.churchId || canonical?.id) {
      return normalizeChurchOperationsSubscriptionFromCanonical(canonical, legacyFallback);
    }
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") throw err;
  }
  return normalizeChurchOperationsSubscriptionRow(legacyFallback || null);
}

async function safeCount(sql, params = []) {
  try {
    const row = await db.one(sql, params);
    return Number(row?.count || 0);
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return 0;
    throw err;
  }
}

const ACCOUNTANT_CONFIGURABLE_TABS = ["dashboard", "transactions", "statements", "funds", "forms", "qr", "members"];
const ACCOUNTANT_DEFAULT_TABS = ["dashboard", "transactions", "statements"];
const PRAYER_POLICY_EDITABLE_ROLES = [
  "super",
  "admin",
  "pastor",
  "prayer_team_lead",
  "volunteer",
  "usher",
  "teacher",
  "kids_team",
  "connect_group_leader",
  "comms",
  "finance",
];
const DEFAULT_PRAYER_STAFF_POLICY = Object.freeze({
  blockedRoles: ["finance"],
  assignRoles: ["super", "admin", "pastor", "prayer_team_lead"],
  readAllRoles: ["super", "admin", "pastor", "prayer_team_lead"],
});
const CHURCH_STAFF_ROLES = new Set([
  "super",
  "admin",
  "accountant",
  "finance",
  "pastor",
  "kids_team",
  "connect_group_leader",
  "comms",
  "volunteer",
  "usher",
  "teacher",
  "prayer_team_lead",
  "secretary",
]);

function normalizeAccountantTabs(value) {
  const list = Array.isArray(value) ? value : [];
  const seen = new Set();
  const out = [];
  for (const raw of list) {
    const key = normalize(raw).toLowerCase();
    if (!key) continue;
    if (!ACCOUNTANT_CONFIGURABLE_TABS.includes(key)) continue;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(key);
  }
  return out;
}

function normalizeChurchStaffRole(role) {
  const raw = normalize(role).toLowerCase();
  if (raw === "accountant") return "finance";
  return raw;
}

function normalizePrayerPolicyRoleList(value) {
  const list = Array.isArray(value) ? value : [];
  const seen = new Set();
  const out = [];
  for (const raw of list) {
    const role = normalizeChurchStaffRole(raw);
    if (!role) continue;
    if (!CHURCH_STAFF_ROLES.has(role)) continue;
    if (!PRAYER_POLICY_EDITABLE_ROLES.includes(role)) continue;
    if (seen.has(role)) continue;
    seen.add(role);
    out.push(role);
  }
  return out;
}

function normalizePrayerPolicyOverrides(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return {};
  const out = {};
  if (Object.prototype.hasOwnProperty.call(value, "blockedRoles")) {
    out.blockedRoles = normalizePrayerPolicyRoleList(value.blockedRoles);
  }
  if (Object.prototype.hasOwnProperty.call(value, "assignRoles")) {
    out.assignRoles = normalizePrayerPolicyRoleList(value.assignRoles);
  }
  if (Object.prototype.hasOwnProperty.call(value, "readAllRoles")) {
    out.readAllRoles = normalizePrayerPolicyRoleList(value.readAllRoles);
  }
  return out;
}

function resolvePrayerPolicyConfig(settings) {
  const overrides = normalizePrayerPolicyOverrides(settings?.prayerPolicy || {});
  const blockedRoles = Object.prototype.hasOwnProperty.call(overrides, "blockedRoles")
    ? overrides.blockedRoles
    : DEFAULT_PRAYER_STAFF_POLICY.blockedRoles;
  const assignRoles = Object.prototype.hasOwnProperty.call(overrides, "assignRoles")
    ? overrides.assignRoles
    : DEFAULT_PRAYER_STAFF_POLICY.assignRoles;
  const readAllRoles = Object.prototype.hasOwnProperty.call(overrides, "readAllRoles")
    ? overrides.readAllRoles
    : DEFAULT_PRAYER_STAFF_POLICY.readAllRoles;
  return {
    blockedRoles,
    assignRoles,
    readAllRoles,
    hasCustom: Object.keys(overrides).length > 0,
  };
}

function serializePrayerPolicyForResponse(settings) {
  const resolved = resolvePrayerPolicyConfig(settings);
  return {
    blockedRoles: resolved.blockedRoles,
    assignRoles: resolved.assignRoles,
    readAllRoles: resolved.readAllRoles,
    hasCustom: resolved.hasCustom,
  };
}

function makeTemporaryPassword() {
  return crypto.randomBytes(24).toString("base64url");
}

async function createOrPromoteAdminMember(
  t,
  { churchId, fullName, phone, email, passwordHash = null, termsAcceptedAt = null, termsVersion = null }
) {
  const normalizedEmail = normalizeEmail(email);
  const normalizedPhone = normalizePhone(phone);
  const normalizedName = normalize(fullName) || "Church Admin";
  if (!normalizedEmail && !normalizedPhone) {
    throw new Error("Admin email or phone is required");
  }

  const hasTermsAcceptedAt = await hasColumn("members", "terms_accepted_at").catch(() => false);
  const hasTermsVersion = await hasColumn("members", "terms_version").catch(() => false);
  const normalizedTermsAcceptedAt = termsAcceptedAt ? new Date(termsAcceptedAt) : null;
  const normalizedTermsVersion =
    typeof termsVersion === "number" && Number.isFinite(termsVersion)
      ? termsVersion
      : Number.isFinite(Number(termsVersion))
        ? Number(termsVersion)
        : null;

  const existing = await t.oneOrNone(
    `
    select id, full_name, phone, email, role, church_id, password_hash
    from members
    where (coalesce($1::text, '') <> '' and lower(coalesce(email, '')) = lower($1::text))
       or (coalesce($2::text, '') <> '' and coalesce(phone, '') = $2::text)
    order by created_at asc
    limit 1
    `,
    [normalizedEmail, normalizedPhone]
  );

  if (existing) {
    if (String(existing.church_id || "") !== String(churchId || "")) {
      await assertChurchCanAddMember(t, churchId);
    }
    const updateSet = [
      `full_name = coalesce(nullif($2, ''), full_name)`,
      `phone = coalesce(nullif($3, ''), phone)`,
      `email = coalesce(nullif($4, ''), email)`,
      `role = 'admin'`,
      `church_id = $5`,
      // organization_id too, or the sync trigger puts an account from another church back in its old church
      `organization_id = $5`,
    ];
    const updateParams = [existing.id, normalizedName, normalizedPhone || null, normalizedEmail || null, churchId];
    if (passwordHash) {
      updateSet.push(`password_hash = $6`);
      updateParams.push(passwordHash);
    }
    if (hasTermsAcceptedAt && normalizedTermsAcceptedAt) {
      updateSet.push(`terms_accepted_at = coalesce(terms_accepted_at, $${updateParams.length + 1})`);
      updateParams.push(normalizedTermsAcceptedAt);
    }
    if (hasTermsVersion && normalizedTermsVersion !== null) {
      updateSet.push(`terms_version = coalesce(terms_version, $${updateParams.length + 1})`);
      updateParams.push(normalizedTermsVersion);
    }

    const updated = await t.one(
      `
      update members
      set
        ${updateSet.join(",\n        ")},
        updated_at = now()
      where id = $1
      returning id, full_name as "fullName", phone, email, role, church_id as "churchId"
      `,
      updateParams
    );

    return {
      member: updated,
      created: false,
      temporaryPassword: null,
    };
  }

  await assertChurchCanAddMember(t, churchId);
  const temporaryPassword = passwordHash ? null : makeTemporaryPassword();
  const finalPasswordHash = passwordHash || (await bcrypt.hash(temporaryPassword, 10));
  const insertColumns = ["full_name", "phone", "email", "password_hash", "role", "church_id", "created_at", "updated_at"];
  const insertValues = [
    "$1",
    "nullif($2, '')",
    "nullif($3, '')",
    "$4",
    "'admin'",
    "$5",
    "now()",
    "now()",
  ];
  const insertParams = [normalizedName, normalizedPhone || null, normalizedEmail || null, finalPasswordHash, churchId];

  if (hasTermsAcceptedAt && normalizedTermsAcceptedAt) {
    insertColumns.push("terms_accepted_at");
    insertValues.push(`$${insertParams.length + 1}`);
    insertParams.push(normalizedTermsAcceptedAt);
  }
  if (hasTermsVersion && normalizedTermsVersion !== null) {
    insertColumns.push("terms_version");
    insertValues.push(`$${insertParams.length + 1}`);
    insertParams.push(normalizedTermsVersion);
  }

  const createdMember = await t.one(
    `
    insert into members (${insertColumns.join(", ")})
    values (${insertValues.join(", ")})
    returning id, full_name as "fullName", phone, email, role, church_id as "churchId"
    `,
    insertParams
  );

  return {
    member: createdMember,
    created: true,
    temporaryPassword,
  };
}

/* The pastor named in onboarding gets registered with the church (founder 2026-09-29: "when churches register in
   onboarding and add pastors, the pastor gets registered"): a record with the Pastor role and the title Senior pastor,
   so they have a diary, show in the pastors' lists and can sign in to the app with their phone to claim it. Nothing
   is created when the admin is the pastor (same phone or email), and a person already in another church is left there. */
export async function createOnboardingChurchLogin(t, { churchId, churchName, fullName, phone, email, passwordHash = null, termsAcceptedAt = null, termsVersion = null }) {
  const loginEmail = normalizeEmail(email);
  const holderPhone = normalizePhone(phone);
  const holderName = normalize(fullName) || "Church admin";
  const taken = loginEmail ? await t.oneOrNone("select id, church_id, account_type from members where lower(email) = $1 limit 1", [loginEmail]) : null;
  if (!loginEmail || (taken && taken.account_type !== "OFFICE")) {
    return createOrPromoteAdminMember(t, { churchId, fullName, phone, email, passwordHash, termsAcceptedAt, termsVersion });
  }
  if (taken && String(taken.church_id) === String(churchId)) {
    const row = await t.one(`select id, full_name as "fullName", phone, email, role, church_id as "churchId" from members where id = $1`, [taken.id]);
    return { member: row, created: false, temporaryPassword: null, churchLogin: true };
  }
  if (taken) throw Object.assign(new Error("That admin email is already another church's login."), { statusCode: 409 });

  // the person who signed up: their own record in this church, unclaimed until they sign in to the app with this phone
  let holder = holderPhone
    ? await t.oneOrNone(
        `select id, church_id from members where deleted_at is null and coalesce(phone, '') = $1
            and coalesce(account_type, 'PERSONAL') = 'PERSONAL' order by (church_id = $2) desc, created_at asc limit 1`,
        [holderPhone, churchId]
      )
    : null;
  if (!holder) {
    await assertChurchCanAddMember(t, churchId);
    holder = await t.one(
      `insert into members (full_name, phone, password_hash, role, church_id, created_at, updated_at)
       values ($1, nullif($2, ''), $3, 'member', $4, now(), now()) returning id, church_id`,
      [holderName, holderPhone || null, await bcrypt.hash(crypto.randomUUID(), 10), churchId]
    );
    await t.none("savepoint holder_claim");
    try {
      await t.none("update members set profile_claimed_at = null, profile_claim_source = 'IMPORTED' where id = $1", [holder.id]);
      await t.none("release savepoint holder_claim");
    } catch (err) {
      await t.none("rollback to savepoint holder_claim");
      if (err?.code !== "42703") throw err;
    }
  }

  const temporaryPassword = passwordHash ? null : makeTemporaryPassword();
  const finalHash = passwordHash || (await bcrypt.hash(temporaryPassword, 10));
  const login = await t.one(
    `insert into members (full_name, email, password_hash, role, church_id, account_type, used_by_member_pk, email_verified, email_verified_at, created_at, updated_at)
     values ($1, $2, $3, 'admin', $4, 'OFFICE', $5, true, now(), now(), now())
     returning id, full_name as "fullName", phone, email, role, church_id as "churchId"`,
    [`${normalize(churchName) || "Church"} admin`, loginEmail, finalHash, churchId, holder.id]
  );
  // the sign-up already verified this email and accepted the terms
  const hasTermsAcceptedAt = await hasColumn("members", "terms_accepted_at").catch(() => false);
  const hasTermsVersion = await hasColumn("members", "terms_version").catch(() => false);
  if (hasTermsAcceptedAt && termsAcceptedAt) await t.none("update members set terms_accepted_at = $2 where id = $1", [login.id, new Date(termsAcceptedAt)]);
  if (hasTermsVersion && Number.isFinite(Number(termsVersion)) && termsVersion !== null) await t.none("update members set terms_version = $2 where id = $1", [login.id, Number(termsVersion)]);
  await t.none(
    "insert into church_login_holders (church_id, login_member_pk, member_pk, member_name) values ($1, $2, $3, $4)",
    [churchId, login.id, holder.id, holderName]
  );
  return { member: login, created: true, temporaryPassword, churchLogin: true, holderMemberId: holder.id };
}

export async function ensureOnboardingPastorMember(t, { churchId, fullName, phone, email, adminMemberId = null }) {
  const name = normalize(fullName);
  const normalizedPhone = normalizePhone(phone);
  const normalizedEmail = normalizeEmail(email);
  if (!name || (!normalizedPhone && !normalizedEmail)) return { status: "skipped" };
  // The church's admin login is not a person (founder 2026-11-20: Faith Tabernacle's admin email was changed to the
  // pastor's email, "what is going to pastors profile?"). When the pastor's email is the church login's email, the
  // login keeps the email and the pastor still gets their own profile, found or made by phone. Before this the login
  // itself was taken for the pastor and no pastor profile was made.
  const existing = await t.oneOrNone(
    `select id, church_id, role from members
      where deleted_at is null
        and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
        and ((coalesce($1::text, '') <> '' and coalesce(phone, '') = $1::text)
          or (coalesce($2::text, '') <> '' and lower(coalesce(email, '')) = lower($2::text)))
      order by created_at asc limit 1`,
    [normalizedPhone, normalizedEmail]
  );
  if (existing) {
    if (adminMemberId && existing.id === adminMemberId) return { status: "admin_is_pastor", memberId: existing.id };
    if (existing.church_id && String(existing.church_id) !== String(churchId)) return { status: "in_another_church", memberId: existing.id };
    const role = String(existing.role || "").toLowerCase();
    // An admin whose details are the pastor's already has the pastor's diary; nothing to change.
    if (String(existing.church_id || "") === String(churchId) && ["admin", "owner"].includes(role)) return { status: "admin_is_pastor", memberId: existing.id };
    await t.none(
      `update members set church_id = $2, organization_id = $2,
          role = case when lower(coalesce(role, 'member')) in ('member', 'volunteer') then 'pastor' else role end,
          staff_title = coalesce(nullif(staff_title, ''), 'Senior pastor'), updated_at = now()
        where id = $1`,
      [existing.id, churchId]
    );
    return { status: role === "pastor" ? "already_pastor" : "promoted", memberId: existing.id };
  }
  // an email can belong to one account: if a church login (or a tablet) already has it, the pastor's profile is made
  // by phone alone, and with no phone there is nothing to make it from
  const emailTaken = normalizedEmail ? await t.oneOrNone("select 1 from members where lower(email) = lower($1) limit 1", [normalizedEmail]) : null;
  if (emailTaken && !normalizedPhone) return { status: "email_is_church_login" };
  await assertChurchCanAddMember(t, churchId);
  const placeholder = await bcrypt.hash(crypto.randomUUID(), 10);
  const created = await t.one(
    `insert into members (full_name, phone, email, password_hash, role, church_id, staff_title, created_at, updated_at)
     values ($1, nullif($2, ''), nullif($3, ''), $4, 'pastor', $5, 'Senior pastor', now(), now())
     returning id`,
    [name, normalizedPhone || null, emailTaken ? null : normalizedEmail || null, placeholder, churchId]
  );
  // Unclaimed until the pastor signs in to the app with this phone, like people the office adds.
  await t.none("savepoint pastor_claim");
  try {
    await t.none("update members set profile_claimed_at = null, profile_claim_source = 'IMPORTED' where id = $1", [created.id]);
    await t.none("release savepoint pastor_claim");
  } catch (err) {
    await t.none("rollback to savepoint pastor_claim");
    if (err?.code !== "42703") throw err;
  }
  return { status: "created", memberId: created.id };
}

function normalizeTransactionSourceFilter(rawSource) {
  const key = normalize(rawSource).toUpperCase();
  if (!key) return [];
  if (key === "SUBSCRIPTION" || key === "GROWTH_SUBSCRIPTION") return ["CHURPAY_GROWTH_SUBSCRIPTION"];
  if (key === "TICKETS" || key === "TICKET") return ["EVENT_TICKET"];
  if (key === "EXTERNAL") return ["EXTERNAL_GIVE"];
  if (key === "DIRECT") return ["DIRECT_APP"];
  if (key === "ONLINE") return ["ONLINE"];
  if (key === "EVENT") return ["EVENT_REGISTRATION"];
  if (key === "EVENTS") return ["EVENT_REGISTRATION", "EVENT_TICKET"];
  return [key];
}

function buildTransactionFilter({ churchId, fundId, provider, status, source, search, from, to }) {
  const where = ["1=1"];
  const params = [];
  let idx = 1;

  if (churchId) {
    where.push(`t.church_id = $${idx}`);
    params.push(churchId);
    idx++;
  }

  if (fundId) {
    where.push(`t.fund_id = $${idx}`);
    params.push(fundId);
    idx++;
  }

  if (provider) {
    where.push(`lower(coalesce(t.provider, '')) = $${idx}`);
    params.push(String(provider).toLowerCase());
    idx++;
  }

  if (status) {
    const normalizedStatus = String(status).toUpperCase();
    where.push(`${TX_STATUS_EXPR} = $${idx}`);
    params.push(normalizedStatus);
    idx++;
  }

  if (source) {
    const sourceValues = normalizeTransactionSourceFilter(source);
    if (sourceValues.length === 1) {
      where.push(`upper(${PI_SOURCE_TEXT_SQL}) = $${idx}`);
      params.push(sourceValues[0]);
      idx++;
    } else if (sourceValues.length > 1) {
      where.push(`upper(${PI_SOURCE_TEXT_SQL}) = any($${idx}::text[])`);
      params.push(sourceValues);
      idx++;
    }
  }

  if (search) {
    const term = `%${String(search).trim()}%`;
    where.push(
      `(coalesce(t.reference, '') ilike $${idx} or coalesce(t.provider_payment_id, '') ilike $${idx} or coalesce(pi.m_payment_id, '') ilike $${idx} or coalesce(pi.provider_intent_ref, '') ilike $${idx} or coalesce(pi.payer_name, pi.member_name, '') ilike $${idx} or coalesce(pi.payer_phone, pi.member_phone, '') ilike $${idx} or coalesce(pi.payer_email, '') ilike $${idx} or coalesce(c.name, '') ilike $${idx} or coalesce(f.name, '') ilike $${idx})`
    );
    params.push(term);
    idx++;
  }

  if (from) {
    where.push(`t.created_at >= $${idx}`);
    params.push(from);
    idx++;
  }

  if (to) {
    where.push(`t.created_at <= $${idx}`);
    params.push(to);
    idx++;
  }

  return { where, params, nextParamIndex: idx };
}

const SUPPORT_TICKET_STATUSES = new Set(["OPEN", "PENDING", "RESOLVED", "CLOSED"]);
const SUPPORT_TICKET_PRIORITIES = new Set(["LOW", "NORMAL", "HIGH", "URGENT"]);

function normalizeSupportTicketStatus(value, fallback = "OPEN") {
  const status = normalize(value).toUpperCase();
  return SUPPORT_TICKET_STATUSES.has(status) ? status : fallback;
}

function normalizeSupportTicketPriority(value, fallback = "NORMAL") {
  const priority = normalize(value).toUpperCase();
  return SUPPORT_TICKET_PRIORITIES.has(priority) ? priority : fallback;
}

function serializeSupportTicket(row = {}) {
  return {
    id: row.id,
    churchId: row.churchId || null,
    churchName: row.churchName || null,
    subject: row.subject || "",
    body: row.body || "",
    status: row.status || "OPEN",
    priority: row.priority || "NORMAL",
    assigneeEmail: row.assigneeEmail || null,
    createdBy: row.createdBy || null,
    source: row.source || null,
    createdAt: row.createdAt || null,
    updatedAt: row.updatedAt || null,
    firstResponseAt: row.firstResponseAt || null,
    churchVisible: row.churchVisible === true,
    kind: row.kind || "QUESTION",
    waitingSince: row.waitingSince || null,
    waitingHours: row.waitingSince ? Math.round((Date.now() - new Date(row.waitingSince).getTime()) / 36e5) : null,
  };
}

function serializeSupportNote(row = {}) {
  return {
    id: row.id,
    targetType: row.targetType || "",
    targetId: row.targetId || "",
    churchId: row.churchId || null,
    churchName: row.churchName || null,
    authorEmail: row.authorEmail || null,
    body: row.body || "",
    createdAt: row.createdAt || null,
  };
}

router.post("/login", superLoginRateLimiter, async (req, res) => {
  try {
    const result = await authenticateSuperAdmin(req.body?.identifier || req.body?.email, req.body?.password);
    if (!result.ok) return res.status(result.status).json({ error: result.error });

    if (!superTwoFactorEnabled()) {
      return res.json({
        ok: true,
        token: result.token,
        profile: result.profile,
      });
    }

    const destinationEmail = normalizeEmail(result.profile?.email);
    if (!destinationEmail) {
      return res.status(400).json({
        error: "Super admin account needs an email address before two-factor sign-in can be used.",
        code: "TWO_FACTOR_EMAIL_REQUIRED",
      });
    }

    const challenge = await issueLoginTwoFactorChallenge({
      role: "super",
      memberId: null,
      identifier: destinationEmail,
      email: destinationEmail,
      recipientName: result.profile?.fullName || "there",
      phone: result.twoFactorPhone || null,
      ownPhoneOnly: ["SALES", "ACCOUNTANT", "HR", "STANDBY"].includes(result.profile?.superRole), // a rep or staff code never goes to the owner's phone
    });

    return res.json({
      ok: true,
      requiresTwoFactor: true,
      code: "TWO_FACTOR_REQUIRED",
      twoFactor: {
        challengeId: challenge.challengeId,
        channel: challenge.channel,
        emailMasked: challenge.emailMasked,
        whatsappMasked: challenge.whatsappMasked || null,
        expiresAt: challenge.expiresAt,
        role: challenge.role,
      },
    });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[super/login] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// Super admin forgot password - generates reset token and sends email
router.post("/forgot-password", superRecoveryRateLimiter, async (req, res) => {
  try {
    const email = normalizeEmail(req.body?.email);
    if (!email) {
      return res.status(400).json({ error: "Email is required" });
    }

    const config = await getResolvedSuperAdminConfig();
    if (!config.email || email !== config.email) {
      // A sales rep resets their own CRM password by email (founder 2026-10-14: 'Sine forgot her crm password',
      // 'add it'); only an active rep with a sales sign-in. The answer never says whether the email exists.
      const rep = await db.oneOrNone(
        `select r.full_name as "fullName" from super_admin_credentials c join sales_reps r on lower(r.email) = lower(c.email)
         where lower(c.email) = $1 and c.super_role = 'SALES' and r.active = true limit 1`,
        [email]
      ).catch(() => null);
      if (rep) {
        const challenge = createVerificationChallenge();
        const resetLink = `${normalizePublicWebBaseUrl()}/super/login/?for=sales&token=${encodeURIComponent(challenge.token)}`;
        await db.none(
          `update super_admin_credentials
           set reset_token_hash = $2, reset_code_hash = $3, reset_expires_at = $4, reset_sent_at = now(), reset_used_at = null, updated_at = now()
           where lower(email) = $1 and super_role = 'SALES'`,
          [email, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
        );
        const mail = buildBrandedInfoEmail({
          subject: "Reset your Churpay CRM password",
          recipientName: String(rep.fullName || "").split(/\s+/)[0] || "there",
          headline: "Reset your CRM password",
          intro: "Use the secure link below to choose a new password for the Churpay CRM.",
          statusPill: "CRM PASSWORD RESET",
          details: [
            ["Email", email],
            ["Expires", new Date(challenge.expiresAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg" })],
          ],
          notes: ["If you did not ask for this, ignore this email. Your password stays the same."],
          actionLabel: "Choose a new password",
          actionUrl: resetLink,
          webBaseUrl: normalizePublicWebBaseUrl(),
        });
        const delivery = await sendEmail({ to: email, ...mail });
        if (process.env.NODE_ENV !== "production") console.log("[super/forgot-password] sales reset", delivery, resetLink);
      }
      return res.json({ ok: true, message: "If that email exists, a reset link has been sent." });
    }

    await ensureStoredSuperAdminCredential(config);
    const challenge = createVerificationChallenge();
    const resetLink = `${normalizePublicWebBaseUrl()}/super/login/?token=${encodeURIComponent(challenge.token)}`;

    await db.none(
      `
      update super_admin_credentials
      set
        reset_token_hash = $2,
        reset_code_hash = $3,
        reset_expires_at = $4,
        reset_sent_at = now(),
        reset_used_at = null,
        updated_at = now()
      where lower(email) = $1
      `,
      [email, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
    );

    const mail = buildBrandedInfoEmail({
      subject: "Reset your Churpay super admin password",
      recipientName: "Super Admin",
      headline: "Password Reset Requested",
      intro: "Use the secure link below to reset your Churpay super admin password.",
      statusPill: "SUPER ADMIN RESET",
      details: [
        ["Email", email],
        ["Expires", new Date(challenge.expiresAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg" })],
      ],
      notes: ["If you did not request this reset, you can ignore this email."],
      actionLabel: "Reset Password",
      actionUrl: resetLink,
      webBaseUrl: normalizePublicWebBaseUrl(),
    });
    const delivery = await sendEmail({ to: email, ...mail });

    if (process.env.NODE_ENV !== "production") {
      console.log("[super/forgot-password] delivery", delivery);
      console.log("[super/forgot-password] Reset link:", resetLink);
    }

    return res.json({ ok: true, message: "If that email exists, a reset link has been sent." });
  } catch (err) {
    console.error("[super/forgot-password] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/reset-password/status", superRecoveryRateLimiter, async (req, res) => {
  try {
    const token = String(req.query?.token || "").trim();
    if (!token) {
      return res.status(400).json({ error: "Reset token is required" });
    }

    const credential = await loadResetRowForToken(token);
    const valid =
      !!credential?.resetTokenHash &&
      !credential?.resetUsedAt &&
      !verificationExpired(credential.resetExpiresAt) &&
      verificationTokenMatches(token, credential.resetTokenHash);

    if (!valid) {
      return res.status(401).json({ valid: false, error: "This reset link is invalid or has already been used." });
    }

    return res.json({ ok: true, valid: true });
  } catch (err) {
    console.error("[super/reset-password/status] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// Super admin reset password - validates token and updates password
router.post("/reset-password", superRecoveryRateLimiter, async (req, res) => {
  try {
    const { token, newPassword } = req.body || {};

    if (!token || !newPassword) {
      return res.status(400).json({ error: "Token and new password are required" });
    }

    if (typeof newPassword !== "string" || newPassword.length < 8) {
      return res.status(400).json({ error: "Password must be at least 8 characters" });
    }

    const credential = await loadResetRowForToken(token);
    const email = normalizeEmail(credential?.email);
    if (!email || !credential?.resetTokenHash) {
      return res.status(401).json({ error: "Invalid or expired reset token" });
    }

    if (credential.resetUsedAt) {
      return res.status(401).json({ error: "This reset link has already been used. Request a new one." });
    }

    if (verificationExpired(credential.resetExpiresAt)) {
      return res.status(401).json({ error: "Invalid or expired reset token" });
    }

    if (!verificationTokenMatches(token, credential.resetTokenHash)) {
      return res.status(401).json({ error: "Invalid or expired reset token" });
    }

    const passwordHash = await bcrypt.hash(newPassword, 10);
    await db.none(
      `
      update super_admin_credentials
      set
        password_hash = $2,
        reset_token_hash = null,
        reset_code_hash = null,
        reset_expires_at = null,
        reset_sent_at = now(),
        reset_used_at = now(),
        updated_at = now()
      where lower(email) = $1
      `,
      [email, passwordHash]
    );

    return res.json({ ok: true, message: "Password reset successful." });
  } catch (err) {
    console.error("[super/reset-password] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/login/verify-2fa", superLoginRateLimiter, async (req, res) => {
  try {
    const verification = await verifyLoginTwoFactorChallenge({
      challengeId: req.body?.challengeId,
      role: "super",
      code: req.body?.code,
      token: req.body?.token,
    });
    if (!verification.ok) {
      return res.status(verification.status || 400).json({ error: verification.error, code: verification.code });
    }

    const challengeEmail = normalizeEmail(verification.challenge?.email);
    const storedCredential = challengeEmail ? await loadSuperAdminCredentialResetRow(challengeEmail) : null;
    const fallbackConfig = await getResolvedSuperAdminConfig();
    const config =
      storedCredential?.passwordHash
        ? {
            email: storedCredential.email,
            superRole: normalizeSuperRole(storedCredential.superRole),
          }
        : fallbackConfig;
    if (!config?.email || !challengeEmail || challengeEmail !== config.email) {
      return res.status(401).json({ error: "Invalid credentials" });
    }
    const role = normalizeSuperRole(config.superRole);
    const salesRep = role === "SALES" ? await loadSalesRepForSignIn(config.email) : null;
    if (role === "SALES" && !salesRep?.active) {
      return res.status(401).json({ error: "Invalid credentials" });
    }

    return res.json({
      ok: true,
      token: signSuperToken(config.email, role),
      profile: {
        role: "super",
        superRole: role,
        email: config.email,
        fullName: superProfileName(role, salesRep),
      },
    });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[super/login/verify-2fa] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/login/resend-2fa", superLoginRateLimiter, async (req, res) => {
  try {
    const result = await resendLoginTwoFactorChallenge({
      challengeId: req.body?.challengeId,
      role: "super",
    });
    if (!result.ok) {
      return res.status(result.status || 400).json({ error: result.error, code: result.code });
    }
    const challenge = result.challenge;
    return res.json({
      ok: true,
      requiresTwoFactor: true,
      code: "TWO_FACTOR_REQUIRED",
      twoFactor: {
        challengeId: challenge.challengeId,
        channel: challenge.channel,
        emailMasked: challenge.emailMasked,
        whatsappMasked: challenge.whatsappMasked || null,
        expiresAt: challenge.expiresAt,
        role: challenge.role,
      },
    });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[super/login/resend-2fa] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/me", requireSuperRole("OWNER", "SUPPORT", "SALES", "ACCOUNTANT", "HR", "STANDBY"), async (req, res) => {
  const config = await getResolvedSuperAdminConfig();
  const role = normalizeSuperRole(req.superAdmin?.superRole || config.superRole);
  let salesRep = role === "SALES" ? await loadSalesRepForSignIn(req.superAdmin?.email) : null;
  if (role === "SALES" && !salesRep?.active) return res.status(401).json({ error: "Unauthorized" });
  // staff (accountant, HR, standby): switched off in Admin › Staff access means signed out at once
  if (["ACCOUNTANT", "HR", "STANDBY"].includes(role)) {
    salesRep = await db.oneOrNone(`select full_name as "fullName", active from company_staff where lower(email) = lower($1) and role = $2`, [req.superAdmin?.email, role]).catch(() => null);
    if (!salesRep?.active) return res.status(401).json({ error: "Unauthorized" });
  }
  return res.json({
    profile: {
      role: "super",
      superRole: role,
      email: normalizeEmail(req.superAdmin?.email) || config.email || "super@churpay.com",
      fullName: superProfileName(role, salesRep),
    },
  });
});

router.get("/ping", requireSuperAdmin, (req, res) => {
  return res.json({ ok: true, super: req.superAdmin?.email });
});

router.get("/paystack/banks", requireSuperOwner, async (req, res) => {
  try {
    const banks = await listPaystackBanks({
      country: req.query?.country || "south africa",
      perPage: req.query?.perPage || 100,
    });
    return res.json({ ok: true, banks });
  } catch (err) {
    const statusCode = Number(err?.statusCode || 503);
    if (statusCode >= 400 && statusCode < 500) {
      return res.status(statusCode).json({ error: err?.message || "Could not load Paystack banks." });
    }
    console.error("[super/paystack/banks] error", err?.message || err, err?.stack);
    return res.status(statusCode).json({ error: err?.message || "Paystack banks are not available." });
  }
});

router.get("/analytics/overview", requireSuperOwner, async (req, res) => {
  try {
    const days = Math.min(Math.max(Number(req.query.days || DEFAULT_ANALYTICS_DAYS), 7), 90);
    const [internal, ga4] = await Promise.all([loadInternalWebsiteAnalytics(days), loadGoogleAnalyticsOverview(days)]);
    return res.json({
      ok: true,
      analytics: { internal, ga4 },
      meta: {
        generatedAt: new Date().toISOString(),
        days,
      },
    });
  } catch (err) {
    console.error("[super/analytics] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get(["/dashboard/summary", "/dashboard/overview"], requireSuperOwner, async (req, res) => {
  try {
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : null;
    const from = parseDate(req.query.from, false);
    const to = parseDate(req.query.to, true);
    const hasChurchActive = await hasColumn("churches", "active").catch(() => false);
    const hasOnboardingRequests = await hasTable("church_onboarding_requests").catch(() => false);

    // Without a church filter, the platform figures leave out the sales demo church (is_demo): it is seeded showroom
    // data, not giving, churches or revenue.
    const NOT_DEMO_CHURCH = "(select id from churches where coalesce(is_demo, false) = true)";
    const churchFilterSql = churchId ? " and t.church_id = $1" : ` and t.church_id not in ${NOT_DEMO_CHURCH}`;
    const churchFilterParams = churchId ? [churchId] : [];
    const sastMonthStartSql =
      "(date_trunc('month', now() at time zone 'Africa/Johannesburg') at time zone 'Africa/Johannesburg')";

    const totalRow = await db.one(
      `
      select
        coalesce(sum(case when t.created_at >= now() - interval '1 day' then t.amount else 0 end), 0)::numeric(12,2) as today_total,
        coalesce(sum(case when t.created_at >= now() - interval '7 day' then t.amount else 0 end), 0)::numeric(12,2) as week_total,
        coalesce(sum(case when t.created_at >= now() - interval '30 day' then t.amount else 0 end), 0)::numeric(12,2) as month_total,
        coalesce(sum(case when t.created_at >= now() - interval '1 day' then coalesce(t.platform_fee_amount,0) else 0 end), 0)::numeric(12,2) as today_fee_total,
        coalesce(sum(case when t.created_at >= now() - interval '7 day' then coalesce(t.platform_fee_amount,0) else 0 end), 0)::numeric(12,2) as week_fee_total,
        coalesce(sum(case when t.created_at >= now() - interval '30 day' then coalesce(t.platform_fee_amount,0) else 0 end), 0)::numeric(12,2) as month_fee_total,
        coalesce(sum(case when t.created_at >= now() - interval '1 day' then coalesce(t.superadmin_cut_amount,0) else 0 end), 0)::numeric(12,2) as today_superadmin_cut_total,
        coalesce(sum(case when t.created_at >= now() - interval '7 day' then coalesce(t.superadmin_cut_amount,0) else 0 end), 0)::numeric(12,2) as week_superadmin_cut_total,
        coalesce(sum(case when t.created_at >= now() - interval '30 day' then coalesce(t.superadmin_cut_amount,0) else 0 end), 0)::numeric(12,2) as month_superadmin_cut_total,
        coalesce(sum(coalesce(t.amount_gross, t.amount)), 0)::numeric(12,2) as processed_total,
        coalesce(sum(coalesce(t.platform_fee_amount,0)), 0)::numeric(12,2) as fee_total,
        coalesce(sum(coalesce(t.payfast_fee_amount,0)), 0)::numeric(12,2) as payfast_fee_total,
        coalesce(sum(coalesce(t.superadmin_cut_amount,0)), 0)::numeric(12,2) as superadmin_cut_total,
        count(*)::int as total_transactions,
        count(distinct nullif(coalesce(pi.payer_phone, pi.member_phone, pi.payer_name, pi.member_name), ''))::int as total_donors,
        count(*) filter (where upper(coalesce(pi.status, 'PAID')) = 'FAILED')::int as failed_payments,
        count(*) filter (where upper(${PI_SOURCE_TEXT_SQL}) = 'CHURPAY_GROWTH_SUBSCRIPTION')::int as subscription_transactions,
        coalesce(sum(case when upper(${PI_SOURCE_TEXT_SQL}) = 'CHURPAY_GROWTH_SUBSCRIPTION' then t.amount else 0 end), 0)::numeric(12,2) as subscription_total,
        coalesce(sum(case when upper(${PI_SOURCE_TEXT_SQL}) = 'CHURPAY_GROWTH_SUBSCRIPTION' and t.created_at >= ${sastMonthStartSql} then t.amount else 0 end), 0)::numeric(12,2) as subscription_month_total
      from transactions t
      left join payment_intents pi on pi.id = t.payment_intent_id
      where 1=1 ${churchFilterSql}
        and ${NON_TICKET_INTENT_SQL}
      `,
      churchFilterParams
    );

    // Platform fees by the church's plan, over the same payments as the all-time total above, so the split on
    // Finance › Income adds up to it (it was drawn from the last 50 payments).
    const feesByPlan = await db.manyOrNone(
      `
      select upper(coalesce(c.platform_fee_tier, 'STARTER')) as tier,
             coalesce(sum(coalesce(t.platform_fee_amount,0)), 0)::numeric(12,2) as fee,
             coalesce(sum(coalesce(t.amount_gross, t.amount)), 0)::numeric(12,2) as processed
      from transactions t
      join churches c on c.id = t.church_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      where 1=1 ${churchFilterSql}
        and ${NON_TICKET_INTENT_SQL}
      group by 1
      order by 2 desc
      `,
      churchFilterParams
    ).catch((err) => { console.error("[super/dashboard] fees by plan", err?.message || err); return []; });

    const churchesRow = await db.one(
      `
      select
        count(*)::int as total_churches,
        count(*) filter (where ${hasChurchActive ? "coalesce(c.active, true) = true" : "true"})::int as active_churches,
        count(*) filter (where ${hasChurchActive ? "coalesce(c.active, true) = false" : "false"})::int as inactive_churches
      from churches c
      ${churchId ? "where c.id = $1" : "where coalesce(c.is_demo, false) = false"}
      `,
      churchId ? [churchId] : []
    );

    let onboardingRow = {
      total_onboarding: 0,
      pending_onboarding: 0,
      approved_onboarding: 0,
      rejected_onboarding: 0,
    };
    if (hasOnboardingRequests) {
      onboardingRow = await db.one(
        `
        select
          count(*)::int as total_onboarding,
          count(*) filter (where r.verification_status = 'pending')::int as pending_onboarding,
          count(*) filter (where r.verification_status = 'approved')::int as approved_onboarding,
          count(*) filter (where r.verification_status = 'rejected')::int as rejected_onboarding
        from church_onboarding_requests r
        ${churchId ? "where r.approved_church_id = $1" : ""}
        `,
        churchId ? [churchId] : []
      );
    }

    const fundsRow = await db.one(
      `
      select count(*)::int as active_funds
      from funds f
      where coalesce(f.active, true) = true
      ${churchId ? "and f.church_id = $1" : `and f.church_id not in ${NOT_DEMO_CHURCH}`}
      `,
      churchId ? [churchId] : []
    );

    const growthPaidRow = await db.one(
      `
      select
        count(*)::int as transactions,
        coalesce(sum(coalesce(pi.amount_gross, pi.amount)), 0)::numeric(12,2) as total,
        coalesce(
          sum(
            case
              when coalesce(pi.updated_at, pi.created_at) >= ${sastMonthStartSql}
                then coalesce(pi.amount_gross, pi.amount)
              else 0
            end
          ),
          0
        )::numeric(12,2) as month_total
      from payment_intents pi
      where upper(${PI_DIRECT_SOURCE_TEXT_SQL}) = 'CHURPAY_GROWTH_SUBSCRIPTION'
        and upper(coalesce(pi.status, '')) in ('PAID', 'COMPLETE', 'COMPLETED', 'CONFIRMED', 'SUCCESS', 'SUCCESSFUL')
        ${churchId ? "and pi.church_id = $1" : ""}
      `,
      churchId ? [churchId] : []
    );

    const subscriptionSummary = {
      total: 0,
      active: 0,
      trialing: 0,
      pastDue: 0,
      grace: 0,
      suspended: 0,
      canceled: 0,
      monthlyPlans: 0,
      annualPlans: 0,
      projectedMrrCents: 0,
      projectedArrCents: 0,
      renewalsNext30Days: 0,
    };

    try {
      const subscriptionRows = await db.manyOrNone(
        `
        select
          coalesce(
            nullif(s.plan_code, ''),
            case
              when upper(coalesce(c.operations_subscription_plan, '')) in ('CHURCH_PLUS_ANNUAL', 'CHURPAY_CHURCH_PLUS_ANNUAL_14990', 'CHURPAY_CHURCH_PLUS_ANNUAL_14999') then 'CHURCH_PLUS_ANNUAL'
              when upper(coalesce(c.operations_subscription_plan, '')) in ('CHURCH_PLUS_MONTHLY', 'CHURPAY_CHURCH_PLUS_MONTHLY_1499') then 'CHURCH_PLUS_MONTHLY'
              when upper(coalesce(c.operations_subscription_plan, '')) in ('GROWTH_ANNUAL', 'CHURPAY_GROWTH_ANNUAL_4990', 'CHURPAY_GROWTH_ANNUAL_4999') then 'GROWTH_ANNUAL'
              else 'GROWTH_MONTHLY'
            end
          ) as "planCode",
          case
            when upper(coalesce(c.operations_subscription_status, '')) = 'ACTIVE' then 'ACTIVE'
            when upper(coalesce(c.operations_subscription_status, '')) = 'PENDING'
              and c.operations_subscription_started_at is not null
              and (c.operations_subscription_current_period_end is null or c.operations_subscription_current_period_end >= now())
              then 'TRIALING'
            when upper(coalesce(c.operations_subscription_status, '')) = 'PAST_DUE' then 'PAST_DUE'
            when upper(coalesce(c.operations_subscription_status, '')) = 'CANCELLED' then 'CANCELED'
            else coalesce(s.status, 'SUSPENDED')
          end as status,
          coalesce(s.current_period_end, c.operations_subscription_current_period_end) as "currentPeriodEnd"
        from churches c
        left join lateral (
          select *
          from church_subscriptions latest_subscription
          where latest_subscription.church_id = c.id
          order by latest_subscription.updated_at desc nulls last, latest_subscription.created_at desc nulls last
          limit 1
        ) s on true
        ${churchId ? "where c.id = $1" : `where ${hasChurchActive ? "coalesce(c.active, true) = true" : "true"} and coalesce(c.is_demo, false) = false`}
        `,
        churchId ? [churchId] : []
      );

      subscriptionSummary.total = subscriptionRows.length;
      const now = Date.now();
      const renewCutoff = now + 30 * 24 * 60 * 60 * 1000;
      const billableStatuses = new Set(["ACTIVE", "TRIALING", "PAST_DUE", "GRACE"]);

      for (const row of subscriptionRows) {
        const normalizedStatus = normalize(row?.status).toUpperCase();
        if (normalizedStatus === "ACTIVE") subscriptionSummary.active += 1;
        else if (normalizedStatus === "TRIALING") subscriptionSummary.trialing += 1;
        else if (normalizedStatus === "PAST_DUE") subscriptionSummary.pastDue += 1;
        else if (normalizedStatus === "GRACE") subscriptionSummary.grace += 1;
        else if (normalizedStatus === "SUSPENDED") subscriptionSummary.suspended += 1;
        else if (normalizedStatus === "CANCELED") subscriptionSummary.canceled += 1;

        const plan = churchSubscriptionPlanConfig(row?.planCode || "GROWTH_MONTHLY");
        if (billableStatuses.has(normalizedStatus)) {
          if (plan.interval === "year") {
            subscriptionSummary.annualPlans += 1;
            subscriptionSummary.projectedMrrCents += Math.round(Number(plan.priceCents || 0) / 12);
            subscriptionSummary.projectedArrCents += Number(plan.priceCents || 0);
          } else {
            subscriptionSummary.monthlyPlans += 1;
            subscriptionSummary.projectedMrrCents += Number(plan.priceCents || 0);
            subscriptionSummary.projectedArrCents += Number(plan.priceCents || 0) * 12;
          }
        }

        if (normalizedStatus === "ACTIVE" && row?.currentPeriodEnd) {
          const periodEnd = new Date(row.currentPeriodEnd).getTime();
          if (Number.isFinite(periodEnd) && periodEnd >= now && periodEnd <= renewCutoff) {
            subscriptionSummary.renewalsNext30Days += 1;
          }
        }
      }
    } catch (err) {
      if (err?.code !== "42P01" && err?.code !== "42703") throw err;
    }

    const whereData = [];
    const whereParams = [];
    let idx = 1;
    if (churchId) {
      whereData.push(`t.church_id = $${idx}`);
      whereParams.push(churchId);
      idx++;
    } else {
      whereData.push(`t.church_id not in ${NOT_DEMO_CHURCH}`);
    }
    if (from) {
      whereData.push(`t.created_at >= $${idx}`);
      whereParams.push(from);
      idx++;
    }
    if (to) {
      whereData.push(`t.created_at <= $${idx}`);
      whereParams.push(to);
      idx++;
    }

    const recent = await db.manyOrNone(
      `
      select
        t.id,
        t.reference,
        t.amount,
        coalesce(t.platform_fee_amount,0)::numeric(12,2) as "platformFeeAmount",
        coalesce(t.payfast_fee_amount,0)::numeric(12,2) as "payfastFeeAmount",
        coalesce(t.church_net_amount, t.amount)::numeric(12,2) as "churchNetAmount",
        coalesce(t.amount_gross, t.amount)::numeric(12,2) as "amountGross",
        coalesce(t.superadmin_cut_amount,0)::numeric(12,2) as "superadminCutAmount",
        t.channel,
        t.provider,
        ${TX_STATUS_EXPR} as status,
        ${TX_REFUND_JSON_SQL} as refund,
        ${TX_REFUND_JSON_SQL}->>'status' as "refundStatus",
        case when coalesce(${TX_REFUND_JSON_SQL}->>'amount', '') ~ '^[0-9]+(\\.[0-9]+)?$'
          then (${TX_REFUND_JSON_SQL}->>'amount')::numeric(12,2)
          else null
        end as "refundAmount",
        t.created_at as "createdAt",
        c.id as "churchId",
        c.name as "churchName",
        f.id as "fundId",
        ${TX_FUND_CODE_DISPLAY_SQL} as "fundCode",
        ${TX_FUND_NAME_DISPLAY_SQL} as "fundName",
        coalesce(pi.payer_name, pi.member_name) as "memberName",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_phone, pi.member_phone) end as "memberPhone",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_email, null) end as "memberEmail",
        coalesce(pi.payer_type, 'member') as "payerType",
        ${PI_SOURCE_TEXT_SQL} as "paymentSource",
        pi.on_behalf_of_member_id as "onBehalfOfMemberId",
        ob.full_name as "onBehalfOfMemberName",
        ob.phone as "onBehalfOfMemberPhone",
        ob.email as "onBehalfOfMemberEmail"
      from transactions t
      join churches c on c.id = t.church_id
      join funds f on f.id = t.fund_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      left join members ob on ob.id = pi.on_behalf_of_member_id
      ${whereData.length ? `where ${whereData.join(" and ")}` : ""}
      order by t.created_at desc
      limit 10
      `,
      whereParams
    );

    const providerPayoutRows = await db.manyOrNone(
      `
      select
        c.id as "churchId",
        c.name as "churchName",
        lower(coalesce(nullif(t.provider, ''), 'manual')) as provider,
        count(*)::int as "transactionCount",
        coalesce(sum(coalesce(t.amount_gross, t.amount)), 0)::numeric(12,2) as "grossAmount",
        coalesce(sum(coalesce(t.payfast_fee_amount, 0)), 0)::numeric(12,2) as "providerFeeAmount",
        coalesce(sum(coalesce(t.platform_fee_amount, 0)), 0)::numeric(12,2) as "churpayFeeAmount",
        coalesce(sum(coalesce(t.church_net_amount, t.amount)), 0)::numeric(12,2) as "churchPayableAmount",
        max(t.created_at) as "lastTransactionAt"
      from transactions t
      join churches c on c.id = t.church_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      where ${churchId ? "t.church_id = $1" : `t.church_id not in ${NOT_DEMO_CHURCH}`}
        and ${NON_TICKET_INTENT_SQL}
        and upper(coalesce(${PI_SOURCE_TEXT_SQL}, '')) <> 'CHURPAY_GROWTH_SUBSCRIPTION'
        and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED', 'COMPLETED')
        -- "payouts due" is money Paystack still has to settle to a church: online (Paystack) gifts not yet in a
        -- successful payout, whenever they were given. It used to add every gift ever made - cash and manual ones too,
        -- which never pass through Churpay - and showed R160 824 · 316 gifts when R3 128 · 4 were waiting (2026-10-03).
        and lower(coalesce(t.provider, '')) = 'paystack'
        and not exists (
          select 1 from church_payout_transactions pt join church_payouts p on p.id = pt.payout_id
          where pt.transaction_id = t.id and upper(coalesce(p.status, '')) = 'SUCCESS'
        )
      group by c.id, c.name, lower(coalesce(nullif(t.provider, ''), 'manual'))
      order by "churchPayableAmount" desc, c.name asc
      limit 25
      `,
      churchId ? [churchId] : []
    );

    const providerPayoutSummary = providerPayoutRows.reduce(
      (acc, row) => {
        acc.grossAmount += Number(row.grossAmount || 0);
        acc.providerFeeAmount += Number(row.providerFeeAmount || 0);
        acc.churpayFeeAmount += Number(row.churpayFeeAmount || 0);
        acc.churchPayableAmount += Number(row.churchPayableAmount || 0);
        acc.transactionCount += Number(row.transactionCount || 0);
        return acc;
      },
      { grossAmount: 0, providerFeeAmount: 0, churpayFeeAmount: 0, churchPayableAmount: 0, transactionCount: 0 }
    );

    const churches = await db.manyOrNone(
      `select id, name, join_code as "joinCode", created_at as "createdAt" from churches order by created_at desc limit 500`
    );

    res.json({
      summary: {
        todayTotal: Number(totalRow.today_total || 0).toFixed(2),
        weekTotal: Number(totalRow.week_total || 0).toFixed(2),
        monthTotal: Number(totalRow.month_total || 0).toFixed(2),
        totalChurches: Number(churchesRow.total_churches || 0),
        activeChurches: Number(churchesRow.active_churches || 0),
        inactiveChurches: Number(churchesRow.inactive_churches || 0),
        onboardingTotal: Number(onboardingRow.total_onboarding || 0),
        onboardingPending: Number(onboardingRow.pending_onboarding || 0),
        onboardingApproved: Number(onboardingRow.approved_onboarding || 0),
        onboardingRejected: Number(onboardingRow.rejected_onboarding || 0),
        activeFunds: Number(fundsRow.active_funds || 0),
        failedPayments: Number(totalRow.failed_payments || 0),
        totalDonors: Number(totalRow.total_donors || 0),
        totalTransactions: Number(totalRow.total_transactions || 0),
        totalProcessed: Number(totalRow.processed_total || 0).toFixed(2),
        totalFeesCollected: Number(totalRow.fee_total || 0).toFixed(2),
        feesByPlan: feesByPlan.map((r) => ({ tier: r.tier, fee: Number(r.fee || 0), processed: Number(r.processed || 0) })),
        totalProviderFees: Number(totalRow.payfast_fee_total || 0).toFixed(2),
        totalPayfastFees: Number(totalRow.payfast_fee_total || 0).toFixed(2),
        totalSuperadminCut: Number(totalRow.superadmin_cut_total || 0).toFixed(2),
        netPlatformRevenue: (Number(totalRow.fee_total || 0) - Number(totalRow.payfast_fee_total || 0)).toFixed(2),
        todayFeeTotal: Number(totalRow.today_fee_total || 0).toFixed(2),
        weekFeeTotal: Number(totalRow.week_fee_total || 0).toFixed(2),
        monthFeeTotal: Number(totalRow.month_fee_total || 0).toFixed(2),
        todaySuperadminCutTotal: Number(totalRow.today_superadmin_cut_total || 0).toFixed(2),
        weekSuperadminCutTotal: Number(totalRow.week_superadmin_cut_total || 0).toFixed(2),
        monthSuperadminCutTotal: Number(totalRow.month_superadmin_cut_total || 0).toFixed(2),
        subscriptionTransactions: Number(growthPaidRow.transactions || totalRow.subscription_transactions || 0),
        subscriptionTotal: Number(growthPaidRow.total || totalRow.subscription_total || 0).toFixed(2),
        subscriptionMonthTotal: Number(growthPaidRow.month_total || totalRow.subscription_month_total || 0).toFixed(2),
        providerPayoutGross: providerPayoutSummary.grossAmount.toFixed(2),
        providerPayoutFees: providerPayoutSummary.providerFeeAmount.toFixed(2),
        providerPayoutChurpayFees: providerPayoutSummary.churpayFeeAmount.toFixed(2),
        providerPayoutNetPayable: providerPayoutSummary.churchPayableAmount.toFixed(2),
        providerPayoutTransactions: Number(providerPayoutSummary.transactionCount || 0),
        activeSubscriptions: Number(subscriptionSummary.active || 0),
        trialingSubscriptions: Number(subscriptionSummary.trialing || 0),
        pastDueSubscriptions: Number(subscriptionSummary.pastDue || 0),
        graceSubscriptions: Number(subscriptionSummary.grace || 0),
        suspendedSubscriptions: Number(subscriptionSummary.suspended || 0),
        canceledSubscriptions: Number(subscriptionSummary.canceled || 0),
        monthlySubscriptions: Number(subscriptionSummary.monthlyPlans || 0),
        annualSubscriptions: Number(subscriptionSummary.annualPlans || 0),
        projectedMrr: (Number(subscriptionSummary.projectedMrrCents || 0) / 100).toFixed(2),
        projectedArr: (Number(subscriptionSummary.projectedArrCents || 0) / 100).toFixed(2),
        renewalsNext30Days: Number(subscriptionSummary.renewalsNext30Days || 0),
      },
      recentTransactions: recent,
      providerPayouts: providerPayoutRows.map((row) => ({
        ...row,
        grossAmount: Number(row.grossAmount || 0),
        providerFeeAmount: Number(row.providerFeeAmount || 0),
        churpayFeeAmount: Number(row.churpayFeeAmount || 0),
        churchPayableAmount: Number(row.churchPayableAmount || 0),
      })),
      churches,
    });
  } catch (err) {
    console.error("[super/dashboard] error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/churches", requireSuperAdmin, async (req, res) => {
  try {
    const search = String(req.query.search || "").trim();
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const hasActive = await hasColumn("churches", "active");
    // A church that is approved but not connected to Paystack cannot take a cent: the gateway throws
    // "Paystack is not connected for this church". Surface it here so a giver is not the one who finds out.
    const hasPaystackConnected = await hasColumn("churches", "paystack_connected").catch(() => false);
    const hasIsDemo = await hasColumn("churches", "is_demo").catch(() => false);
    const hasOpsSubStatus = await hasColumn("churches", "operations_subscription_status").catch(() => false);
    const hasOpsSubPlan = await hasColumn("churches", "operations_subscription_plan").catch(() => false);
    const hasOpsSubPrice = await hasColumn("churches", "operations_subscription_price_cents").catch(() => false);
    const hasOpsSubCurrency = await hasColumn("churches", "operations_subscription_currency").catch(() => false);
    const hasOpsSubRequestedAt = await hasColumn("churches", "operations_subscription_requested_at").catch(() => false);
    const hasOpsSubStartedAt = await hasColumn("churches", "operations_subscription_started_at").catch(() => false);
    const hasOpsSubCurrentPeriodEnd = await hasColumn(
      "churches",
      "operations_subscription_current_period_end"
    ).catch(() => false);
    const hasOpsSubCancelledAt = await hasColumn("churches", "operations_subscription_cancelled_at").catch(() => false);
    const hasOpsSubNote = await hasColumn("churches", "operations_subscription_note").catch(() => false);
    const hasPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasLogoUrl = await hasColumn("churches", "logo_url").catch(() => false);
    const hasPortalSettings = await hasColumn("churches", "admin_portal_settings").catch(() => false);
    const hasMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasMessagingAllowanceOverride = await hasColumn("churches", "messaging_allowance_override").catch(() => false);

    const where = [];
    const params = [];
    let idx = 1;

    if (search) {
      params.push(`%${search}%`);
      where.push(`(coalesce(c.name, '') ilike $${idx} or coalesce(c.join_code, '') ilike $${idx})`);
      idx++;
    }

    const countRow = await db.one(
      `select count(*)::int as count from churches c ${where.length ? `where ${where.join(" and ")}` : ""}`,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        c.id,
        c.name,
        c.join_code as "joinCode",
        ${hasActive ? "coalesce(c.active, true)" : "true"} as active,
        ${hasPaystackConnected ? "coalesce(c.paystack_connected, false)" : "false"} as "paystackConnected",
        ${hasIsDemo ? "coalesce(c.is_demo, false)" : "false"} as "isDemo",
        ${hasOpsSubStatus ? "coalesce(c.operations_subscription_status, 'INACTIVE')" : "'INACTIVE'"} as "operationsSubscriptionStatus",
        ${hasOpsSubPlan ? "c.operations_subscription_plan" : "null::text"} as "operationsSubscriptionPlan",
        ${hasOpsSubPrice ? "coalesce(c.operations_subscription_price_cents, 49900)" : "49900"}::int as "operationsSubscriptionPriceCents",
        ${hasOpsSubCurrency ? "coalesce(c.operations_subscription_currency, 'ZAR')" : "'ZAR'"} as "operationsSubscriptionCurrency",
        ${hasOpsSubRequestedAt ? "c.operations_subscription_requested_at" : "null::timestamptz"} as "operationsSubscriptionRequestedAt",
        ${hasOpsSubStartedAt ? "c.operations_subscription_started_at" : "null::timestamptz"} as "operationsSubscriptionStartedAt",
        ${
          hasOpsSubCurrentPeriodEnd
            ? "c.operations_subscription_current_period_end"
            : "null::timestamptz"
        } as "operationsSubscriptionCurrentPeriodEnd",
        ${hasOpsSubCancelledAt ? "c.operations_subscription_cancelled_at" : "null::timestamptz"} as "operationsSubscriptionCancelledAt",
        ${hasOpsSubNote ? "c.operations_subscription_note" : "null::text"} as "operationsSubscriptionNote",
        ${hasPlatformFeeTier ? "coalesce(c.platform_fee_tier, 'STARTER')" : "'STARTER'"} as "platformFeeTier",
        ${hasLogoUrl ? "c.logo_url" : "null::text"} as "logoUrl",
        ${hasPortalSettings ? "coalesce(c.admin_portal_settings, '{}'::jsonb)" : "'{}'::jsonb"} as "adminPortalSettings",
        ${hasMessagingTier ? "coalesce(c.messaging_tier, 'STARTER')" : "'STARTER'"} as "messagingTier",
        ${hasMessagingAllowanceOverride ? "c.messaging_allowance_override" : "null::int"} as "messagingAllowanceOverride",
        c.address_line1 as "addressLine1",
        c.address_line2 as "addressLine2",
        c.city,
        c.province,
        c.postal_code as "postalCode",
        c.country,
        c.contact_name as "contactName",
        c.contact_phone as "contactPhone",
        c.contact_email as "contactEmail",
        c.pastor_full_name as "pastorFullName",
        c.pastor_phone as "pastorPhone",
        c.pastor_email as "pastorEmail",
        -- people on the church's books (not kiosk devices); the directory's Members column read 0 because this was missing
        (select count(*)::int from members m where m.church_id = c.id and m.deleted_at is null and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE')) as "memberCount",
        c.created_at as "createdAt"
      from churches c
      ${where.length ? `where ${where.join(" and ")}` : ""}
      order by c.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    let canonicalRows = [];
    const churchIds = rows.map((row) => normalize(row?.id)).filter(Boolean);
    if (churchIds.length) {
      try {
        canonicalRows = await db.manyOrNone(
          `
          select
            id,
            church_id as "churchId",
            plan_code as "planCode",
            status,
            trial_starts_at as "trialStartsAt",
            current_period_start as "currentPeriodStart",
            current_period_end as "currentPeriodEnd",
            past_due_at as "pastDueAt",
            renewal_next_retry_at as "renewalNextRetryAt",
            renewal_last_retry_error as "renewalLastRetryError",
            grace_ends_at as "graceEndsAt",
            canceled_at as "canceledAt",
            created_at as "createdAt",
            updated_at as "updatedAt"
          from church_subscriptions
          where church_id = any($1::uuid[])
          `,
          [churchIds]
        );
      } catch (err) {
        if (err?.code !== "42P01" && err?.code !== "42703") throw err;
      }
    }
    const canonicalByChurchId = new Map(
      canonicalRows.map((row) => [normalize(row?.churchId), row]).filter((entry) => entry[0])
    );
    const normalizedRows = rows.map((row) => {
      const legacySubscription = {
        status: row?.operationsSubscriptionStatus,
        plan: row?.operationsSubscriptionPlan,
        priceCents: row?.operationsSubscriptionPriceCents,
        currency: row?.operationsSubscriptionCurrency,
        requestedAt: row?.operationsSubscriptionRequestedAt,
        startedAt: row?.operationsSubscriptionStartedAt,
        currentPeriodEnd: row?.operationsSubscriptionCurrentPeriodEnd,
        cancelledAt: row?.operationsSubscriptionCancelledAt,
        note: row?.operationsSubscriptionNote,
      };
      let canonical = canonicalByChurchId.get(normalize(row?.id));
      // No subscription row → synthesise a 30-day auto-trial if the church is new enough.
      if (!canonical && row?.createdAt) {
        const createdAt = new Date(row.createdAt);
        const trialEndsAt = new Date(createdAt.getTime() + DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS * 24 * 60 * 60 * 1000);
        if (trialEndsAt.getTime() >= Date.now()) {
          canonical = {
            churchId: normalize(row.id),
            planCode: "GROWTH_MONTHLY",
            status: "TRIALING",
            trialStartsAt: createdAt,
            trialEndsAt,
            currentPeriodStart: createdAt,
            currentPeriodEnd: trialEndsAt,
            pastDueAt: null,
            graceEndsAt: null,
            canceledAt: null,
          };
        }
      }
      const churchOperationsSubscription = canonical
        ? normalizeChurchOperationsSubscriptionFromCanonical(canonical, legacySubscription)
        : normalizeChurchOperationsSubscriptionRow(legacySubscription);
      const platformFee = readPlatformFeeConfigForTier(row?.platformFeeTier, process.env, { allowEnvOverride: false });
      return {
        ...row,
        platformFeeTier: platformFee.tierCode,
        platformFeeTierLabel: platformFee.tierLabel,
        platformFeeTierDisplay: platformFee.tierDisplay,
        platformTier: serializePlatformTierEntitlements(platformFee.tierCode),
        churchOperationsSubscription,
        operationsSubscriptionStatus: churchOperationsSubscription.status,
      };
    });

    res.json({
      churches: normalizedRows,
      meta: { limit, offset, count: Number(countRow.count || 0), returned: normalizedRows.length },
    });
  } catch (err) {
    console.error("[super/churches] list error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches", requireSuperOwner, async (req, res) => {
  try {
    const name = String(req.body?.name || "").trim();
    const requestedJoinCode = String(req.body?.joinCode || "").trim().toUpperCase();
    if (!name) return res.status(400).json({ error: "Church name is required" });

    const joinCode = await ensureUniqueJoinCode({
      db,
      churchName: name,
      desiredJoinCode: requestedJoinCode || null,
    });
    const hasActive = await hasColumn("churches", "active");
    const hasPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasLogoUrl = await hasColumn("churches", "logo_url").catch(() => false);
    const hasMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasMessagingAllowanceOverride = await hasColumn("churches", "messaging_allowance_override").catch(() => false);
    let platformFeeTier = "STARTER";
    if (typeof req.body?.platformFeeTier !== "undefined") {
      const rawTier = String(req.body.platformFeeTier || "").trim();
      const normalizedTier = parsePlatformFeeTierInput(rawTier);
      if (!normalizedTier) {
        return res.status(400).json({ error: "Choose a valid platform fee tier" });
      }
      platformFeeTier = normalizedTier;
    }
    const columns = ["name", "join_code"];
    const values = ["$1", "$2"];
    const params = [name, joinCode];
    const supportFields = [
      ["addressLine1", "address_line1", normalize],
      ["addressLine2", "address_line2", normalize],
      ["city", "city", normalize],
      ["province", "province", normalize],
      ["postalCode", "postal_code", normalize],
      ["country", "country", normalize],
      ["contactName", "contact_name", normalize],
      ["contactPhone", "contact_phone", (value) => normalizePhone(value) || normalize(value)],
      ["contactEmail", "contact_email", (value) => normalizeEmail(value) || normalize(value)],
      ["pastorFullName", "pastor_full_name", normalize],
      ["pastorPhone", "pastor_phone", (value) => normalizePhone(value) || normalize(value)],
      ["pastorEmail", "pastor_email", (value) => normalizeEmail(value) || normalize(value)],
    ];
    if (hasActive) {
      columns.push("active");
      values.push("true");
    }
    if (hasPlatformFeeTier) {
      params.push(platformFeeTier);
      columns.push("platform_fee_tier");
      values.push(`$${params.length}`);
    }
    if (hasLogoUrl && typeof req.body?.logoUrl !== "undefined") {
      params.push(normalize(req.body.logoUrl) || null);
      columns.push("logo_url");
      values.push(`$${params.length}`);
    }
    if (hasMessagingTier && typeof req.body?.messagingTier !== "undefined") {
      const messagingTier = parseMessagingTierInput(req.body.messagingTier);
      if (!messagingTier) return res.status(400).json({ error: "Invalid messaging tier" });
      params.push(messagingTier);
      columns.push("messaging_tier");
      values.push(`$${params.length}`);
    }
    if (hasMessagingAllowanceOverride && typeof req.body?.messagingAllowanceOverride !== "undefined") {
      params.push(parseNullableIntInput(req.body.messagingAllowanceOverride));
      columns.push("messaging_allowance_override");
      values.push(`$${params.length}`);
    }
    for (const [inputKey, columnName, normalizer] of supportFields) {
      if (typeof req.body?.[inputKey] === "undefined") continue;
      params.push(normalizer(req.body[inputKey]) || null);
      columns.push(columnName);
      values.push(`$${params.length}`);
    }
    const row = await db.one(
      `insert into churches (${columns.join(", ")}) values (${values.join(", ")})
       returning id, name, join_code as "joinCode", ${hasActive ? "coalesce(active, true)" : "true"} as active,
       ${hasPlatformFeeTier ? "platform_fee_tier" : "'STARTER'"} as "platformFeeTier",
       ${hasLogoUrl ? "logo_url" : "null::text"} as "logoUrl",
       ${hasMessagingTier ? "messaging_tier" : "'STARTER'"} as "messagingTier",
       ${hasMessagingAllowanceOverride ? "messaging_allowance_override" : "null::int"} as "messagingAllowanceOverride",
       address_line1 as "addressLine1",
       address_line2 as "addressLine2",
       city,
       province,
       postal_code as "postalCode",
       country,
       contact_name as "contactName",
       contact_phone as "contactPhone",
       contact_email as "contactEmail",
       pastor_full_name as "pastorFullName",
       pastor_phone as "pastorPhone",
       pastor_email as "pastorEmail",
       created_at as "createdAt"`,
      params
    );
    const platformFee = readPlatformFeeConfigForTier(row.platformFeeTier, process.env, { allowEnvOverride: false });
    row.platformFeeTier = platformFee.tierCode;
    row.platformFeeTierLabel = platformFee.tierLabel;
    row.platformFeeTierDisplay = platformFee.tierDisplay;
    row.platformTier = serializePlatformTierEntitlements(platformFee.tierCode);
    await ensureLaunchFunds(db, row.id, ["general", "tithe"]);
    await recordSuperAudit(req, {
      action: "CHURCH_CREATED",
      targetType: "church",
      targetId: row.id,
      churchId: row.id,
      metadata: { name: row.name, joinCode: row.joinCode, platformFeeTier: row.platformFeeTier },
    });

    res.status(201).json({ church: row });
  } catch (err) {
    if (err?.code === "23505") return res.status(409).json({ error: "Join code already exists" });
    console.error("[super/churches] create error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/churches/:churchId", requireSuperOwner, async (req, res) => {
  try {
    const churchId = String(req.params.churchId || "").trim();
    if (!churchId) return res.status(400).json({ error: "Church ID is required" });
    const hasActive = await hasColumn("churches", "active");
    const hasPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasLogoUrl = await hasColumn("churches", "logo_url").catch(() => false);
    const hasMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasMessagingAllowanceOverride = await hasColumn("churches", "messaging_allowance_override").catch(() => false);

    const updates = [];
    const params = [];
    let idx = 1;
    const supportFields = [
      ["addressLine1", "address_line1", normalize],
      ["addressLine2", "address_line2", normalize],
      ["city", "city", normalize],
      ["province", "province", normalize],
      ["postalCode", "postal_code", normalize],
      ["country", "country", normalize],
      ["contactName", "contact_name", normalize],
      ["contactPhone", "contact_phone", (value) => normalizePhone(value) || normalize(value)],
      ["contactEmail", "contact_email", (value) => normalizeEmail(value) || normalize(value)],
      ["pastorFullName", "pastor_full_name", normalize],
      ["pastorPhone", "pastor_phone", (value) => normalizePhone(value) || normalize(value)],
      ["pastorEmail", "pastor_email", (value) => normalizeEmail(value) || normalize(value)],
    ];

    if (typeof req.body?.name !== "undefined") {
      const name = String(req.body.name || "").trim();
      if (!name) return res.status(400).json({ error: "Church name is required" });
      updates.push(`name = $${idx++}`);
      params.push(name);
    }

    if (typeof req.body?.joinCode !== "undefined") {
      const joinCode = String(req.body.joinCode || "").trim().toUpperCase();
      if (!joinCode) return res.status(400).json({ error: "Join code is required" });
      updates.push(`join_code = $${idx++}`);
      params.push(joinCode);
    }

    if (hasActive && typeof req.body?.active !== "undefined") {
      updates.push(`active = $${idx++}`);
      params.push(!!req.body.active);
    }

    if (typeof req.body?.platformFeeTier !== "undefined") {
      const rawTier = String(req.body.platformFeeTier || "").trim();
      const tierCode = parsePlatformFeeTierInput(rawTier);
      if (!tierCode) {
        return res.status(400).json({ error: "Invalid platform fee tier" });
      }
      if (!hasPlatformFeeTier) return res.status(400).json({ error: "Platform fee tiers are not available yet" });
      updates.push(`platform_fee_tier = $${idx++}`);
      params.push(tierCode);
    }

    if (typeof req.body?.logoUrl !== "undefined") {
      if (!hasLogoUrl) return res.status(400).json({ error: "Logo URL is not available yet" });
      updates.push(`logo_url = nullif($${idx++}, '')`);
      params.push(normalize(req.body.logoUrl));
    }

    if (typeof req.body?.messagingTier !== "undefined") {
      if (!hasMessagingTier) return res.status(400).json({ error: "Messaging tiers are not available yet" });
      const messagingTier = parseMessagingTierInput(req.body.messagingTier);
      if (!messagingTier) return res.status(400).json({ error: "Invalid messaging tier" });
      updates.push(`messaging_tier = $${idx++}`);
      params.push(messagingTier);
    }

    if (typeof req.body?.messagingAllowanceOverride !== "undefined") {
      if (!hasMessagingAllowanceOverride) return res.status(400).json({ error: "Messaging allowance override is not available yet" });
      updates.push(`messaging_allowance_override = $${idx++}`);
      params.push(parseNullableIntInput(req.body.messagingAllowanceOverride));
    }

    for (const [inputKey, columnName, normalizer] of supportFields) {
      if (typeof req.body?.[inputKey] === "undefined") continue;
      updates.push(`${columnName} = nullif($${idx++}, '')`);
      params.push(normalizer(req.body[inputKey]) || "");
    }

    if (!updates.length) return res.status(400).json({ error: "No updates supplied" });

    params.push(churchId);
    const row = await db.oneOrNone(
      `
      update churches
      set ${updates.join(", ")}
      where id = $${idx}
      returning
        id,
        name,
        join_code as "joinCode",
        ${hasActive ? "coalesce(active, true)" : "true"} as active,
        ${hasPlatformFeeTier ? "platform_fee_tier" : "'STARTER'"} as "platformFeeTier",
        ${hasLogoUrl ? "logo_url" : "null::text"} as "logoUrl",
        ${hasMessagingTier ? "messaging_tier" : "'STARTER'"} as "messagingTier",
        ${hasMessagingAllowanceOverride ? "messaging_allowance_override" : "null::int"} as "messagingAllowanceOverride",
        address_line1 as "addressLine1",
        address_line2 as "addressLine2",
        city,
        province,
        postal_code as "postalCode",
        country,
        contact_name as "contactName",
        contact_phone as "contactPhone",
        contact_email as "contactEmail",
        pastor_full_name as "pastorFullName",
        pastor_phone as "pastorPhone",
        pastor_email as "pastorEmail",
        created_at as "createdAt"
      `,
      params
    );
    if (!row) return res.status(404).json({ error: "Church not found" });
    const platformFee = readPlatformFeeConfigForTier(row.platformFeeTier, process.env, { allowEnvOverride: false });
    row.platformFeeTier = platformFee.tierCode;
    row.platformFeeTierLabel = platformFee.tierLabel;
    row.platformFeeTierDisplay = platformFee.tierDisplay;
    row.platformTier = serializePlatformTierEntitlements(platformFee.tierCode);
    if (!platformTierSupportsChurchLife(row.platformFeeTier) || !platformTierSupportsPayroll(row.platformFeeTier)) {
      const hasAdminPortalSettings = await hasColumn("churches", "admin_portal_settings").catch(() => false);
      if (hasAdminPortalSettings) {
        await db.none(
          `
          update churches
          set admin_portal_settings =
            jsonb_set(
              jsonb_set(
                coalesce(admin_portal_settings, '{}'::jsonb),
                '{churchLifeEnabled}',
                case when $2::boolean then coalesce(coalesce(admin_portal_settings, '{}'::jsonb)->'churchLifeEnabled', 'false'::jsonb) else 'false'::jsonb end,
                true
              ),
              '{payrollEnabled}',
              case when $3::boolean then coalesce(coalesce(admin_portal_settings, '{}'::jsonb)->'payrollEnabled', 'false'::jsonb) else 'false'::jsonb end,
              true
            )
          where id = $1
          `,
          [row.id, platformTierSupportsChurchLife(row.platformFeeTier), platformTierSupportsPayroll(row.platformFeeTier)]
        );
      }
    }
    await recordSuperAudit(req, {
      action: "CHURCH_UPDATED",
      targetType: "church",
      targetId: row.id,
      churchId: row.id,
      metadata: {
        fields: updates.map((entry) => entry.split("=")[0].trim()),
        platformFeeTier: row.platformFeeTier,
        messagingTier: row.messagingTier || null,
      },
    });
    res.json({ church: row });
  } catch (err) {
    if (err?.code === "23505") return res.status(409).json({ error: "Join code already exists" });
    console.error("[super/churches] patch error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.delete("/churches/:churchId", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!churchId) return res.status(400).json({ error: "Church ID is required" });
    if (!isUuid(churchId)) return res.status(400).json({ error: "Church ID must be a valid UUID" });

    const hasActive = await hasColumn("churches", "active");
    const result = await db.tx(async (t) => {
      const church = await t.oneOrNone(
        `
        select
          id,
          name,
          join_code as "joinCode",
          ${hasActive ? "coalesce(active, true)" : "true"} as active,
          created_at as "createdAt"
        from churches
        where id = $1
        `,
        [churchId]
      );
      if (!church) return { ok: false, error: "not_found" };

      const counts = { transactions: 0, paymentIntents: 0 };

      if (hasActive && church.active) {
        return { ok: false, error: "must_disable_first", church };
      }

      try {
        const row = await t.one(`select count(*)::int as count from transactions where church_id = $1`, [churchId]);
        counts.transactions = Number(row.count || 0);
      } catch (err) {
        // Table may not exist in older schemas.
        if (err?.code !== "42P01") throw err;
      }

      try {
        const row = await t.one(`select count(*)::int as count from payment_intents where church_id = $1`, [churchId]);
        counts.paymentIntents = Number(row.count || 0);
      } catch (err) {
        // Table/column may not exist in older schemas.
        if (err?.code !== "42P01" && err?.code !== "42703") throw err;
      }

      if (counts.transactions > 0 || counts.paymentIntents > 0) {
        return { ok: false, error: "has_financial_records", church, counts };
      }

      await t.none(`delete from churches where id = $1`, [churchId]);
      return { ok: true, church, counts };
    });

    if (!result.ok && result.error === "not_found") return res.status(404).json({ error: "Church not found" });

    if (!result.ok && result.error === "must_disable_first") {
      return res.status(409).json({ error: "Disable this church before deleting it.", church: result.church });
    }

    if (!result.ok && result.error === "has_financial_records") {
      return res.status(409).json({
        error: "Cannot delete this church because it has payment/transaction history. Disable it instead.",
        meta: result.counts,
      });
    }

    if (!result.ok) {
      return res.status(500).json({ error: "Internal server error" });
    }

    return res.json({
      ok: true,
      church: result.church,
      meta: result.counts,
    });
  } catch (err) {
    console.error("[super/churches] delete error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.delete("/churches/:churchId/purge", requireSuperOwner, async (req, res) => {
  try {
    if (!isTruthy(process.env.DATA_PURGE_ENABLED)) {
      return res.status(403).json({
        error: "Data purge is disabled. Set DATA_PURGE_ENABLED=true temporarily to allow permanent deletion of test data.",
      });
    }

    const churchId = normalize(req.params.churchId);
    if (!churchId) return res.status(400).json({ error: "Church ID is required" });
    if (!isUuid(churchId)) return res.status(400).json({ error: "Church ID must be a valid UUID" });

    const confirm = normalize(req.query.confirm);
    if (!confirm || confirm !== churchId) {
      return res.status(400).json({
        error: "Missing confirmation. Pass ?confirm=<churchId> to permanently purge this church and its data.",
      });
    }

    const hasActive = await hasColumn("churches", "active");

    const result = await db.tx(async (t) => {
      const church = await t.oneOrNone(
        `
        select
          id,
          name,
          join_code as "joinCode",
          ${hasActive ? "coalesce(active, true)" : "true"} as active,
          created_at as "createdAt"
        from churches
        where id = $1
        `,
        [churchId]
      );
      if (!church) return { ok: false, error: "not_found" };

      if (hasActive && church.active) {
        return { ok: false, error: "must_disable_first", church };
      }

      const counts = {
        transactions: 0,
        paymentIntents: 0,
        givingLinks: 0,
        funds: 0,
        members: 0,
        admins: 0,
        onboardingRequests: 0,
      };

      async function safeCount(sql, params) {
        try {
          const row = await t.one(sql, params);
          return Number(row.count || 0);
        } catch (err) {
          if (err?.code === "42P01" || err?.code === "42703") return 0;
          throw err;
        }
      }

      async function safeDelete(sql, params) {
        try {
          const res = await t.query(sql, params);
          return Number(res.rowCount || 0);
        } catch (err) {
          if (err?.code === "42P01" || err?.code === "42703") return 0;
          throw err;
        }
      }

      counts.transactions = await safeCount(`select count(*)::int as count from transactions where church_id = $1`, [
        churchId,
      ]);
      counts.paymentIntents = await safeCount(`select count(*)::int as count from payment_intents where church_id = $1`, [
        churchId,
      ]);
      counts.givingLinks = await safeCount(`select count(*)::int as count from giving_links where church_id = $1`, [churchId]);
      counts.funds = await safeCount(`select count(*)::int as count from funds where church_id = $1`, [churchId]);
      counts.members = await safeCount(`select count(*)::int as count from members where church_id = $1`, [churchId]);
      counts.admins = await safeCount(`select count(*)::int as count from admins where church_id = $1`, [churchId]);

      if (church.joinCode) {
        counts.onboardingRequests = await safeCount(
          `select count(*)::int as count from church_onboarding_requests where approved_church_id = $1 or requested_join_code = $2`,
          [churchId, church.joinCode]
        );
      } else {
        counts.onboardingRequests = await safeCount(
          `select count(*)::int as count from church_onboarding_requests where approved_church_id = $1`,
          [churchId]
        );
      }

      // Delete in dependency-safe order.
      await safeDelete(`delete from transactions where church_id = $1`, [churchId]);
      await safeDelete(`delete from payment_intents where church_id = $1`, [churchId]);
      await safeDelete(`delete from giving_links where church_id = $1`, [churchId]);
      await safeDelete(`delete from funds where church_id = $1`, [churchId]);
      await safeDelete(`delete from admins where church_id = $1`, [churchId]);
      await safeDelete(`delete from members where church_id = $1`, [churchId]);

      if (church.joinCode) {
        await safeDelete(
          `delete from church_onboarding_requests where approved_church_id = $1 or requested_join_code = $2`,
          [churchId, church.joinCode]
        );
      } else {
        await safeDelete(`delete from church_onboarding_requests where approved_church_id = $1`, [churchId]);
      }

      await safeDelete(`delete from churches where id = $1`, [churchId]);
      return { ok: true, church, counts };
    });

    if (!result.ok && result.error === "not_found") return res.status(404).json({ error: "Church not found" });
    if (!result.ok && result.error === "must_disable_first") {
      return res.status(409).json({ error: "Disable this church before purging it.", church: result.church });
    }
    if (!result.ok) return res.status(500).json({ error: "Internal server error" });

    return res.json({ ok: true, church: result.church, meta: result.counts });
  } catch (err) {
    console.error("[super/churches] purge error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/churches/:churchId", requireSuperAdmin, async (req, res) => {
  try {
    const churchId = String(req.params.churchId || "").trim();
    if (!churchId) return res.status(400).json({ error: "Church ID is required" });
    const hasActive = await hasColumn("churches", "active");
    const hasPortalSettings = await hasColumn("churches", "admin_portal_settings").catch(() => false);
    const hasChurchBankAccounts = await hasTable("church_bank_accounts");
    const hasOpsSubStatus = await hasColumn("churches", "operations_subscription_status").catch(() => false);
    const hasOpsSubPlan = await hasColumn("churches", "operations_subscription_plan").catch(() => false);
    const hasOpsSubPrice = await hasColumn("churches", "operations_subscription_price_cents").catch(() => false);
    const hasOpsSubCurrency = await hasColumn("churches", "operations_subscription_currency").catch(() => false);
    const hasOpsSubRequestedAt = await hasColumn("churches", "operations_subscription_requested_at").catch(() => false);
    const hasOpsSubStartedAt = await hasColumn("churches", "operations_subscription_started_at").catch(() => false);
    const hasOpsSubCurrentPeriodEnd = await hasColumn(
      "churches",
      "operations_subscription_current_period_end"
    ).catch(() => false);
    const hasOpsSubCancelledAt = await hasColumn("churches", "operations_subscription_cancelled_at").catch(() => false);
    const hasOpsSubNote = await hasColumn("churches", "operations_subscription_note").catch(() => false);
    const hasPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasLogoUrl = await hasColumn("churches", "logo_url").catch(() => false);
    const hasMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasMessagingAllowanceOverride = await hasColumn("churches", "messaging_allowance_override").catch(() => false);

    const church = await db.oneOrNone(
      `
      select
        c.id,
        c.name,
        c.join_code as "joinCode",
        ${hasActive ? "coalesce(c.active, true)" : "true"} as active,
        ${hasPortalSettings ? "coalesce(c.admin_portal_settings, '{}'::jsonb)" : "'{}'::jsonb"} as "adminPortalSettings",
        ${hasOpsSubStatus ? "coalesce(c.operations_subscription_status, 'INACTIVE')" : "'INACTIVE'"} as "operationsSubscriptionStatus",
        ${hasOpsSubPlan ? "c.operations_subscription_plan" : "null::text"} as "operationsSubscriptionPlan",
        ${hasOpsSubPrice ? "coalesce(c.operations_subscription_price_cents, 49900)" : "49900"}::int as "operationsSubscriptionPriceCents",
        ${hasOpsSubCurrency ? "coalesce(c.operations_subscription_currency, 'ZAR')" : "'ZAR'"} as "operationsSubscriptionCurrency",
        ${hasOpsSubRequestedAt ? "c.operations_subscription_requested_at" : "null::timestamptz"} as "operationsSubscriptionRequestedAt",
        ${hasOpsSubStartedAt ? "c.operations_subscription_started_at" : "null::timestamptz"} as "operationsSubscriptionStartedAt",
        ${
          hasOpsSubCurrentPeriodEnd
            ? "c.operations_subscription_current_period_end"
            : "null::timestamptz"
        } as "operationsSubscriptionCurrentPeriodEnd",
        ${hasOpsSubCancelledAt ? "c.operations_subscription_cancelled_at" : "null::timestamptz"} as "operationsSubscriptionCancelledAt",
        ${hasOpsSubNote ? "c.operations_subscription_note" : "null::text"} as "operationsSubscriptionNote",
        ${hasPlatformFeeTier ? "coalesce(c.platform_fee_tier, 'STARTER')" : "'STARTER'"} as "platformFeeTier",
        ${hasLogoUrl ? "c.logo_url" : "null::text"} as "logoUrl",
        ${hasMessagingTier ? "coalesce(c.messaging_tier, 'STARTER')" : "'STARTER'"} as "messagingTier",
        ${hasMessagingAllowanceOverride ? "c.messaging_allowance_override" : "null::int"} as "messagingAllowanceOverride",
        c.address_line1 as "addressLine1",
        c.address_line2 as "addressLine2",
        c.city,
        c.province,
        c.postal_code as "postalCode",
        c.country,
        c.contact_name as "contactName",
        c.contact_phone as "contactPhone",
        c.contact_email as "contactEmail",
        c.pastor_full_name as "pastorFullName",
        c.pastor_phone as "pastorPhone",
        c.pastor_email as "pastorEmail",
        c.created_at as "createdAt"
      from churches c
      where c.id = $1
      `,
      [churchId]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });
    const churchPlatformFee = readPlatformFeeConfigForTier(church.platformFeeTier, process.env, { allowEnvOverride: false });
    church.platformFeeTier = churchPlatformFee.tierCode;
    church.platformFeeTierLabel = churchPlatformFee.tierLabel;
    church.platformFeeTierDisplay = churchPlatformFee.tierDisplay;
    church.platformTier = serializePlatformTierEntitlements(churchPlatformFee.tierCode);

    const legacySubscription = {
      status: church.operationsSubscriptionStatus,
      plan: church.operationsSubscriptionPlan,
      priceCents: church.operationsSubscriptionPriceCents,
      currency: church.operationsSubscriptionCurrency,
      requestedAt: church.operationsSubscriptionRequestedAt,
      startedAt: church.operationsSubscriptionStartedAt,
      currentPeriodEnd: church.operationsSubscriptionCurrentPeriodEnd,
      cancelledAt: church.operationsSubscriptionCancelledAt,
      note: church.operationsSubscriptionNote,
    };
    const churchOperationsSubscription = await resolveSuperChurchOperationsSubscription(churchId, legacySubscription);

    const funds = await db.manyOrNone(
      `
      select
        f.id,
        f.code,
        f.name,
        coalesce(f.active, true) as active,
        f.created_at as "createdAt"
      from funds f
      where f.church_id = $1
      order by f.created_at desc
      limit 200
      `,
      [churchId]
    );

    const transactions = await db.manyOrNone(
      `
      select
        t.id,
        t.reference,
        t.amount,
        coalesce(t.platform_fee_amount,0)::numeric(12,2) as "platformFeeAmount",
        coalesce(t.payfast_fee_amount,0)::numeric(12,2) as "payfastFeeAmount",
        coalesce(t.church_net_amount, t.amount)::numeric(12,2) as "churchNetAmount",
        coalesce(t.amount_gross, t.amount)::numeric(12,2) as "amountGross",
        coalesce(t.superadmin_cut_amount,0)::numeric(12,2) as "superadminCutAmount",
        t.channel,
        t.provider,
        t.provider_payment_id as "providerPaymentId",
        ${TX_STATUS_EXPR} as status,
        ${TX_REFUND_JSON_SQL}->>'status' as "refundStatus",
        case when coalesce(${TX_REFUND_JSON_SQL}->>'amount', '') ~ '^[0-9]+(\\.[0-9]+)?$'
          then (${TX_REFUND_JSON_SQL}->>'amount')::numeric(12,2)
          else null
        end as "refundAmount",
        t.created_at as "createdAt",
        f.id as "fundId",
        ${TX_FUND_CODE_DISPLAY_SQL} as "fundCode",
        ${TX_FUND_NAME_DISPLAY_SQL} as "fundName",
        coalesce(pi.payer_name, pi.member_name) as "memberName",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_phone, pi.member_phone) end as "memberPhone",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_email, null) end as "memberEmail",
        coalesce(pi.payer_type, 'member') as "payerType",
        ${PI_SOURCE_TEXT_SQL} as "paymentSource",
        pi.on_behalf_of_member_id as "onBehalfOfMemberId",
        ob.full_name as "onBehalfOfMemberName",
        ob.phone as "onBehalfOfMemberPhone",
        ob.email as "onBehalfOfMemberEmail"
      from transactions t
      join funds f on f.id = t.fund_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      left join members ob on ob.id = pi.on_behalf_of_member_id
      where t.church_id = $1
      order by t.created_at desc
      limit 50
      `,
      [churchId]
    );

    const admins = await db.manyOrNone(
      `
      select
        m.id,
        m.full_name as "fullName",
        m.phone,
        m.email,
        m.role,
        m.created_at as "createdAt"
      from members m
      where m.church_id = $1 and lower(m.role) in ('admin', 'accountant', 'finance', 'pastor', 'kids_team', 'connect_group_leader', 'comms', 'volunteer', 'usher', 'teacher', 'prayer_team_lead', 'secretary')
      order by m.created_at desc
      `,
      [churchId]
    );

    const bankAccounts = hasChurchBankAccounts
      ? await db.manyOrNone(
          `
          select
            id,
            bank_name as "bankName",
            account_name as "accountName",
            account_number as "accountNumber",
            branch_code as "branchCode",
            account_type as "accountType",
            coalesce(is_primary, false) as "isPrimary",
            verification_status as "verificationStatus",
            verification_provider as "verificationProvider",
            verified_account_name as "verifiedAccountName",
            verified_account_number as "verifiedAccountNumber",
            verified_bank_code as "verifiedBankCode",
            verified_at as "verifiedAt",
            verification_error as "verificationError",
            created_at as "createdAt",
            updated_at as "updatedAt"
          from church_bank_accounts
          where church_id = $1
          order by is_primary desc, created_at asc
          `,
          [churchId]
        )
      : [];

    const paystackStatus = await getChurchPaystackStatus(churchId).catch((err) => ({
      connected: false,
      error: err?.message || "Paystack status unavailable",
    }));

    // what the church gave at sign-up, for the Edit church form: it fills any empty field and shows the registration
    // number, representative and admin from the documents (founder 2026-10-03). The ID number stays masked.
    const signupRow = await db.oneOrNone(
      `select o.id as "requestId", o.church_address_line1 as "addressLine1", o.church_address_line2 as "addressLine2", o.church_city as "city",
              o.church_province as "province", o.church_postal_code as "postalCode", o.church_country as "country",
              o.church_contact_name as "contactName", o.church_contact_phone as "contactPhone", o.church_contact_email as "contactEmail",
              o.pastor_full_name as "pastorFullName", o.pastor_phone as "pastorPhone", o.pastor_email as "pastorEmail",
              o.admin_full_name as "adminFullName", o.admin_phone as "adminPhone", o.admin_email as "adminEmail",
              o.registration_number as "registrationNumber", o.representative_id_number as "idRaw",
              o.representative_authority_type as "representativeAuthorityType", o.church_size_category as "churchSizeCategory",
              o.subscription_plan_code as "subscriptionPlanCode", o.verified_at as "approvedAt"
         from church_onboarding_requests o
        where o.approved_church_id = $1
        order by o.verified_at desc nulls last, o.created_at desc limit 1`,
      [church.id]
    ).catch(() => null);
    const signup = signupRow ? { ...signupRow, representativeIdNumberMasked: maskIdNumber(signupRow.idRaw), idRaw: undefined } : null;
    if (signup) delete signup.idRaw;
    res.json({ church, churchOperationsSubscription, funds, transactions, admins, bankAccounts, paystackStatus, signup });
  } catch (err) {
    console.error("[super/church] detail error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.put("/churches/:churchId/bank-accounts", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });

    const hasChurchBankAccounts = await hasTable("church_bank_accounts");
    if (!hasChurchBankAccounts) {
      return res.status(503).json({ error: "Bank accounts upgrade in progress. Run migrations and retry." });
    }

    const inputAccounts = Array.isArray(req.body?.bankAccounts) ? req.body.bankAccounts : [];
    const normalized = inputAccounts
      .map((row) => ({
        bankName: normalize(row?.bankName),
        accountName: normalize(row?.accountName),
        accountNumber: normalizeAccountNumber(row?.accountNumber),
        branchCode: normalizeBranchCode(row?.branchCode),
        accountType: normalize(row?.accountType),
        isPrimary: !!row?.isPrimary,
      }))
      .filter((row) => row.bankName || row.accountName || row.accountNumber || row.branchCode || row.accountType);

    if (!normalized.length) return res.status(400).json({ error: "At least one bank account is required" });
    if (normalized.length > 5) return res.status(400).json({ error: "A maximum of 5 bank accounts is supported" });

    for (const acct of normalized) {
      if (!acct.bankName || !acct.accountName || !acct.accountNumber) {
        return res.status(400).json({ error: "Each bank account must include bankName, accountName, and accountNumber" });
      }
    }

    const primaryCount = normalized.reduce((acc, row) => acc + (row.isPrimary ? 1 : 0), 0);
    if (primaryCount > 1) return res.status(400).json({ error: "Only one primary bank account is allowed" });
    if (primaryCount === 0) normalized[0].isPrimary = true;

    const result = await db.tx(async (t) => {
      const exists = await t.oneOrNone("select id, name from churches where id=$1", [churchId]);
      if (!exists) return { notFound: true };

      const mismatch = normalized
        .map((account) =>
          validateChurchSettlementAccountName({
            churchName: exists.name,
            accountName: account.accountName,
          })
        )
        .find((validation) => !validation.ok);
      if (mismatch) {
        return {
          bankAccountNameMismatch: true,
          bankAccountNameMismatchReason: mismatch.reason,
          bankAccountNameMismatchCode: mismatch.code,
          bankAccountNameMismatchDetails: {
            churchName: mismatch.churchName || exists.name,
            accountName: mismatch.accountName || null,
          },
        };
      }

      await t.none("delete from church_bank_accounts where church_id=$1", [churchId]);
      for (const acct of normalized) {
        await t.none(
          `
          insert into church_bank_accounts (
            church_id,
            bank_name,
            account_name,
            account_number,
            branch_code,
            account_type,
            is_primary,
            verification_status,
            created_at,
            updated_at
          ) values ($1,$2,$3,$4,nullif($5,''),nullif($6,''),$7,'pending',now(),now())
          `,
          [
            churchId,
            acct.bankName,
            acct.accountName,
            acct.accountNumber,
            acct.branchCode || null,
            acct.accountType || null,
            !!acct.isPrimary,
          ]
        );
      }

      const rows = await t.manyOrNone(
        `
        select
          id,
          bank_name as "bankName",
          account_name as "accountName",
          account_number as "accountNumber",
          branch_code as "branchCode",
          account_type as "accountType",
          coalesce(is_primary, false) as "isPrimary",
          verification_status as "verificationStatus",
          verification_provider as "verificationProvider",
          verified_account_name as "verifiedAccountName",
          verified_account_number as "verifiedAccountNumber",
          verified_bank_code as "verifiedBankCode",
          verified_at as "verifiedAt",
          verification_error as "verificationError",
          created_at as "createdAt",
          updated_at as "updatedAt"
        from church_bank_accounts
        where church_id = $1
        order by is_primary desc, created_at asc
        `,
        [churchId]
      );

      return { bankAccounts: rows };
    });

    if (result?.notFound) return res.status(404).json({ error: "Church not found" });
    if (result?.bankAccountNameMismatch) {
      return res.status(409).json({
        error:
          result.bankAccountNameMismatchReason ||
          "Settlement account holder must clearly match the church or ministry name before bank details can be saved.",
        code: result.bankAccountNameMismatchCode || "SETTLEMENT_ACCOUNT_NAME_MISMATCH",
        details: result.bankAccountNameMismatchDetails || null,
      });
    }
    await recordSuperAudit(req, {
      action: "CHURCH_BANK_ACCOUNTS_UPDATED",
      targetType: "church",
      targetId: churchId,
      churchId,
      metadata: { count: result.bankAccounts?.length || 0 },
    });
    return res.json({ ok: true, churchId, bankAccounts: result.bankAccounts || [] });
  } catch (err) {
    console.error("[super/churches/bank-accounts] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/:churchId/bank-accounts/:bankAccountId/verify", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    const bankAccountId = normalize(req.params.bankAccountId);
    if (!isUuid(churchId) || !isUuid(bankAccountId)) return res.status(400).json({ error: "Invalid churchId or bankAccountId" });

    const row = await db.oneOrNone(
      `
      select
        ba.id,
        ba.church_id,
        ba.bank_name,
        ba.account_name,
        ba.account_number,
        ba.branch_code,
        c.name as church_name
      from church_bank_accounts ba
      join churches c on c.id = ba.church_id
      where ba.id = $1 and ba.church_id = $2
      limit 1
      `,
      [bankAccountId, churchId]
    );
    if (!row) return res.status(404).json({ error: "Bank account not found" });

    const bankCode = normalize(req.body?.bankCode || row.branch_code || row.bank_name);
    if (!bankCode) {
      return res.status(400).json({
        error: "Bank code is required before this account can be verified.",
        code: "BANK_CODE_REQUIRED",
      });
    }

    let resolved = null;
    let verificationStatus = "verification_failed";
    let verificationError = null;
    try {
      resolved = await resolvePaystackBankAccount({
        accountNumber: row.account_number,
        bankCode,
        accountName: row.account_name,
        accountType: row.account_type || row.bank_name,
        documentType: req.body?.documentType,
        documentNumber: req.body?.documentNumber,
      });
      const nameCheck = validateChurchSettlementAccountName({
        churchName: row.church_name,
        accountName: resolved?.accountName,
      });
      verificationStatus = nameCheck.ok ? "verified" : "name_mismatch";
      verificationError = nameCheck.ok ? null : nameCheck.reason;
    } catch (err) {
      verificationError = err?.message || "Bank account verification failed.";
    }

    const updated = await db.one(
      `
      update church_bank_accounts
      set
        verification_status = $3,
        verification_provider = 'paystack',
        verified_account_name = nullif($4, ''),
        verified_account_number = nullif($5, ''),
        verified_bank_code = nullif($6, ''),
        verified_at = now(),
        verification_error = nullif($7, ''),
        updated_at = now()
      where id = $1 and church_id = $2
      returning
        id,
        bank_name as "bankName",
        account_name as "accountName",
        account_number as "accountNumber",
        branch_code as "branchCode",
        account_type as "accountType",
        coalesce(is_primary, false) as "isPrimary",
        verification_status as "verificationStatus",
        verification_provider as "verificationProvider",
        verified_account_name as "verifiedAccountName",
        verified_account_number as "verifiedAccountNumber",
        verified_bank_code as "verifiedBankCode",
        verified_at as "verifiedAt",
        verification_error as "verificationError",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [
        bankAccountId,
        churchId,
        verificationStatus,
        resolved?.accountName || "",
        resolved?.accountNumber || row.account_number,
        resolved?.bankCode || bankCode,
        verificationError || "",
      ]
    );

    await recordSuperAudit(req, {
      action: "CHURCH_BANK_ACCOUNT_VERIFIED",
      targetType: "church_bank_account",
      targetId: bankAccountId,
      churchId,
      metadata: {
        status: verificationStatus,
        bankCode,
        verifiedAccountName: updated.verifiedAccountName || null,
        error: verificationError || null,
      },
    });

    const statusCode = verificationStatus === "verification_failed" ? 422 : verificationStatus === "name_mismatch" ? 409 : 200;
    return res.status(statusCode).json({
      ok: verificationStatus === "verified",
      status: verificationStatus,
      bankAccount: updated,
      error: verificationError || null,
    });
  } catch (err) {
    console.error("[super/churches/bank-accounts/verify] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/:churchId/paystack/connect", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });

    const church = await db.oneOrNone(
      `
      select
        id,
        name,
        contact_email,
        contact_name,
        contact_phone,
        pastor_email,
        pastor_full_name,
        pastor_phone,
        paystack_last_connect_status
      from churches
      where id = $1
      limit 1
      `,
      [churchId]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });
    const wasPaused = String(church.paystack_last_connect_status || "").toLowerCase() === "paused";

    const savedBankAccount = await getPrimaryChurchPaystackBankAccount(churchId);
    const settlementBank = normalize(req.body?.settlementBank || req.body?.bankCode || savedBankAccount?.branchCode || savedBankAccount?.bankName);
    const accountNumber = normalizeAccountNumber(req.body?.accountNumber || savedBankAccount?.accountNumber);
    const accountHolderName = normalize(
      req.body?.accountName || req.body?.accountHolderName || req.body?.accountHolder || savedBankAccount?.accountName
    );
    const businessName = normalize(req.body?.businessName || church.name || savedBankAccount?.accountName);

    if (!settlementBank || !accountNumber) {
      return res.status(400).json({
        error: "Settlement bank and account number are required. Add a primary church bank account first.",
        code: "PAYSTACK_BANK_DETAILS_REQUIRED",
      });
    }
    if (String(savedBankAccount?.verificationStatus || "").toLowerCase() !== "verified") {
      return res.status(409).json({
        error: "Primary bank account must be verified before Paystack settlement can be connected.",
        code: "BANK_ACCOUNT_VERIFICATION_REQUIRED",
        details: {
          verificationStatus: savedBankAccount?.verificationStatus || "pending",
          verificationError: savedBankAccount?.verificationError || null,
        },
      });
    }
    const settlementNameCheck = validateChurchSettlementAccountName({
      churchName: church.name,
      accountName: savedBankAccount?.verifiedAccountName || accountHolderName,
    });
    if (!settlementNameCheck.ok) {
      return res.status(409).json({
        error:
          settlementNameCheck.reason ||
          "Settlement account holder must clearly match the church or ministry name before Paystack can be connected.",
        code: settlementNameCheck.code || "SETTLEMENT_ACCOUNT_NAME_MISMATCH",
        details: {
          churchName: settlementNameCheck.churchName || church.name || null,
          accountName: settlementNameCheck.accountName || accountHolderName || null,
        },
      });
    }

    const result = await connectChurchPaystackSubaccount({
      churchId,
      businessName,
      settlementBank,
      accountNumber,
      primaryContactEmail: normalize(req.body?.primaryContactEmail || church.contact_email || church.pastor_email || req.superAdmin?.email),
      primaryContactName: normalize(req.body?.primaryContactName || church.contact_name || church.pastor_full_name || req.superAdmin?.fullName),
      primaryContactPhone: normalize(req.body?.primaryContactPhone || church.contact_phone || church.pastor_phone),
    });
    const paystackStatus = await getChurchPaystackStatus(churchId);
    console.info("[super/churches/paystack/connect] connected", {
      churchId,
      superAdminId: req.superAdmin?.id || null,
      subaccountCode: result?.subaccount?.subaccount_code || null,
    });
    await recordSuperAudit(req, {
      action: "CHURCH_PAYSTACK_CONNECTED",
      targetType: "church",
      targetId: churchId,
      churchId,
      metadata: {
        subaccountCode: result?.subaccount?.subaccount_code || null,
        accountLast4: paystackStatus?.accountLast4 || null,
      },
    });
    // a paused church is told giving is back on
    const notice = wasPaused && paystackStatus?.connected ? await sendChurchGivingNotice(req, { churchId, churchName: church.name, kind: "RESUMED" }).catch(() => null) : null;
    return res.json({
      ok: true,
      churchId,
      subaccountCode: result?.subaccount?.subaccount_code || null,
      paystackStatus,
      notice,
    });
  } catch (err) {
    const statusCode = Number(err?.statusCode || 500);
    if (statusCode >= 400 && statusCode < 500) {
      return res.status(statusCode).json({ error: err?.message || "Could not connect Paystack." });
    }
    if (["PAYSTACK_DISABLED", "PAYSTACK_STORAGE_NOT_READY", "PAYSTACK_CURRENCY_UNSUPPORTED"].includes(String(err?.code || ""))) {
      return res.status(Number(err?.statusCode || 503)).json({ error: err?.message || "Paystack is not ready." });
    }
    console.error("[super/churches/paystack/connect] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// The church is told in writing when online giving is paused, and again when it is back on (founder 2026-10-25:
// 'paused the church because of this email but no written email'): its contact, its pastor and its admins and pastors.
async function churchGivingNoticeRecipients(churchId) {
  const rows = await db.any(
    `select lower(nullif(trim(c.contact_email), '')) as email from churches c where c.id = $1
     union select lower(nullif(trim(c.pastor_email), '')) from churches c where c.id = $1
     union select lower(nullif(trim(m.email), '')) from members m
      where m.church_id = $1 and m.deleted_at is null and lower(coalesce(m.role, '')) in ('admin', 'pastor')`,
    [churchId]
  );
  return [...new Set(rows.map((r) => r.email).filter((e) => e && /@/.test(e)))].slice(0, 8);
}
async function sendChurchGivingNotice(req, { churchId, churchName, kind, reason, at }) {
  const to = await churchGivingNoticeRecipients(churchId);
  const mail = buildChurchGivingNotice({ kind, churchName, reason, at: at || new Date(), webBaseUrl: normalizeWebBaseUrl() });
  const sent = [];
  const failed = [];
  for (const email of to) {
    try {
      const delivery = await sendEmail({ to: email, ...mail, replyTo: req.superAdmin?.email || null });
      if (delivery?.provider === "log" && delivery?.detail !== "test address, not sent") throw new Error("email not delivered");
      sent.push(email);
    } catch (err) {
      failed.push(email);
      console.error("[super/churches/giving-notice] email failed", err?.message || err);
    }
  }
  await recordSuperAudit(req, { action: kind === "RESUMED" ? "CHURCH_GIVING_RESUMED_NOTICE" : "CHURCH_GIVING_PAUSED_NOTICE", targetType: "church", targetId: churchId, churchId, metadata: { churchName, reason: reason || null, sent: sent.length, failed: failed.length } });
  return { sent, failed, noRecipients: !to.length };
}

router.post("/churches/:churchId/paystack/disconnect", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });

    const church = await db.oneOrNone("select id, name from churches where id = $1 limit 1", [churchId]);
    if (!church) return res.status(404).json({ error: "Church not found" });

    const reason =
      normalize(req.body?.reason) ||
      "Paused from super admin compliance review pending KYB/bank settlement correction.";
    await disconnectChurchPaystackSubaccount(churchId);
    await db.none(
      `
      update churches
      set
        paystack_last_connect_status = 'paused',
        paystack_last_connect_error = $2,
        paystack_last_connect_attempt_at = now()
      where id = $1
      `,
      [churchId, reason]
    );
    const paystackStatus = await getChurchPaystackStatus(churchId);

    await recordSuperAudit(req, {
      action: "CHURCH_PAYSTACK_PAUSED",
      targetType: "church",
      targetId: churchId,
      churchId,
      metadata: {
        reason,
        churchName: church.name || null,
        subaccountCode: paystackStatus?.subaccountCode || null,
      },
    });
    // the church reads why, what still works and how to switch giving back on
    const notice = req.body?.notifyChurch === false ? null : await sendChurchGivingNotice(req, { churchId, churchName: church.name, kind: "PAUSED", reason: normalize(req.body?.churchReason) || reason });

    return res.json({ ok: true, churchId, paystackStatus, notice });
  } catch (err) {
    console.error("[super/churches/paystack/disconnect] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// the written notice again (or for a church paused before the notice existed)
router.post("/churches/:churchId/paystack/pause-notice", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const church = await db.oneOrNone("select id, name, paystack_last_connect_status as status, paystack_last_connect_error as reason, paystack_last_connect_attempt_at as \"pausedAt\" from churches where id = $1 limit 1", [churchId]);
    if (!church) return res.status(404).json({ error: "Church not found" });
    if (String(church.status || "").toLowerCase() !== "paused") return res.status(409).json({ error: "Online giving is not paused for this church." });
    const notice = await sendChurchGivingNotice(req, { churchId, churchName: church.name, kind: "PAUSED", reason: normalize(req.body?.churchReason) || church.reason, at: church.pausedAt });
    return res.json({ ok: true, notice });
  } catch (err) {
    console.error("[super/churches/paystack/pause-notice] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/churches/:churchId/admin-portal-settings", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const body = req.body && typeof req.body === "object" && !Array.isArray(req.body) ? req.body : {};
    const hasAccountantTabs = Object.prototype.hasOwnProperty.call(body, "accountantTabs");
    const hasPrayerPolicy = Object.prototype.hasOwnProperty.call(body, "prayerPolicy");
    const hasPortalSettings = Object.prototype.hasOwnProperty.call(body, "portalSettings");
    if (!hasAccountantTabs && !hasPrayerPolicy && !hasPortalSettings) {
      return res.status(400).json({ error: "No portal settings changes provided." });
    }

    let existingSettings = {};
    let churchPlatformFeeTier = "STARTER";
    try {
      const hasPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
      const row = await db.oneOrNone(
        `
        select
          coalesce(admin_portal_settings, '{}'::jsonb) as settings,
          ${hasPlatformFeeTier ? "coalesce(platform_fee_tier, 'STARTER')" : "'STARTER'"} as "platformFeeTier"
        from churches
        where id = $1
        `,
        [churchId]
      );
      if (!row) return res.status(404).json({ error: "Church not found" });
      const settings = row?.settings;
      existingSettings = settings && typeof settings === "object" && !Array.isArray(settings) ? settings : {};
      churchPlatformFeeTier = row?.platformFeeTier || "STARTER";
    } catch (err) {
      if (err?.code === "42703") {
        return res.status(503).json({ error: "Portal settings not available yet. Run migrations and retry." });
      }
      throw err;
    }

    const nextSettings = { ...existingSettings };

    if (hasAccountantTabs) {
      const accountantTabs = normalizeAccountantTabs(body.accountantTabs || []);
      if (!accountantTabs.length) {
        return res.status(400).json({ error: "Select at least one accountant tab." });
      }
      nextSettings.accountantTabs = accountantTabs;
    }

    if (hasPrayerPolicy) {
      const prayerPolicyOverrides = normalizePrayerPolicyOverrides(body.prayerPolicy || {});
      if (Object.keys(prayerPolicyOverrides).length) nextSettings.prayerPolicy = prayerPolicyOverrides;
      else delete nextSettings.prayerPolicy;
    }

    if (hasPortalSettings) {
      const portalSettings = body.portalSettings && typeof body.portalSettings === "object" && !Array.isArray(body.portalSettings)
        ? body.portalSettings
        : {};
      const supportedFlags = [
        "volunteersEnabled",
        "communicationsEnabled",
        "payrollEnabled",
        "projectsEnabled",
        "churchLifeEnabled",
        "classicCutoverNudgeEnabled",
      ];
      for (const key of supportedFlags) {
        if (typeof portalSettings[key] === "undefined") continue;
        nextSettings[key] = !!portalSettings[key];
      }
    }

    Object.assign(nextSettings, applyPlatformTierPortalRules(nextSettings, churchPlatformFeeTier));

    const accountantTabs = normalizeAccountantTabs(nextSettings?.accountantTabs || []);
    const prayerPolicy = serializePrayerPolicyForResponse(nextSettings);

    try {
      await db.none(
        `
        update churches
        set admin_portal_settings = $2::jsonb
        where id = $1
        `,
        [churchId, JSON.stringify(nextSettings)]
      );
    } catch (err) {
      if (err?.code === "42703") {
        return res.status(503).json({ error: "Portal settings not available yet. Run migrations and retry." });
      }
      throw err;
    }

    await recordSuperAudit(req, {
      action: "CHURCH_PORTAL_SETTINGS_UPDATED",
      targetType: "church",
      targetId: churchId,
      churchId,
      metadata: {
        accountantTabsChanged: hasAccountantTabs,
        prayerPolicyChanged: hasPrayerPolicy,
        portalSettingsChanged: hasPortalSettings,
      },
    });

    return res.json({ ok: true, churchId, settings: { accountantTabs, prayerPolicy, portalSettings: nextSettings } });
  } catch (err) {
    console.error("[super/churches/admin-portal-settings] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/churches/:churchId/operations-subscription", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });

    const forbiddenFields = [
      "plan",
      "priceCents",
      "currency",
      "requestedAt",
      "startedAt",
      "currentPeriodEnd",
      "cancelledAt",
    ];
    const attemptedForbiddenField = forbiddenFields.find((key) => typeof req.body?.[key] !== "undefined");
    if (attemptedForbiddenField) {
      return res.status(400).json({
        error: "Manual plan, price, currency, and date edits are disabled. Super can only pause or deactivate.",
      });
    }

    const status = normalize(req.body?.status).toUpperCase();
    if (!status) {
      return res.status(400).json({ error: "status is required (PAST_DUE, GRACE, or CANCELLED)." });
    }
    if (!CHURCH_OPERATIONS_MANUAL_STATUS_VALUES.has(status)) {
      return res.status(400).json({ error: "Super can only set status to PAST_DUE, GRACE, or CANCELLED." });
    }

    const note = normalize(req.body?.note).slice(0, 500) || null;
    let providerCancellation = null;
    if (status === "CANCELLED") {
      const currentSubscription = await loadChurchSubscription(churchId);
      const provider = normalize(currentSubscription?.provider).toLowerCase();
      const providerSubscriptionId = normalize(currentSubscription?.providerSubscriptionId);
      if (provider === "paystack" && providerSubscriptionId) {
        try {
          providerCancellation = await disablePaystackSubscriptionByCode(providerSubscriptionId);
        } catch (err) {
          console.error("[super/churches/operations-subscription] Paystack disable error", err?.message || err);
          return res.status(err?.statusCode || 502).json({
            error: "Could not cancel the Paystack renewal. Please try again before cancelling Growth locally.",
            code: err?.code || "PAYSTACK_SUBSCRIPTION_CANCEL_FAILED",
          });
        }
      }
    }
    const legacyStatus = status === "GRACE" ? "PAST_DUE" : status;
    const legacyRow = await db.tx(async (t) => {
      const row = await t.oneOrNone(
        `
        update churches
        set
          operations_subscription_status = $2,
          operations_subscription_cancelled_at = case
            when $2 = 'CANCELLED' then coalesce(operations_subscription_cancelled_at, now())
            else null
          end,
          operations_subscription_note = case
            when $3::text is null then operations_subscription_note
            else $3::text
          end
        where id = $1
        returning
          coalesce(operations_subscription_status, 'INACTIVE') as status,
          operations_subscription_plan as plan,
          coalesce(operations_subscription_price_cents, 49900)::int as "priceCents",
          coalesce(operations_subscription_currency, 'ZAR') as currency,
          operations_subscription_requested_at as "requestedAt",
          operations_subscription_started_at as "startedAt",
          operations_subscription_current_period_end as "currentPeriodEnd",
          operations_subscription_cancelled_at as "cancelledAt",
          operations_subscription_note as note
        `,
        [churchId, legacyStatus, note]
      );
      if (!row) return null;

      const canonicalStatus = status === "CANCELLED" ? "CANCELED" : status === "GRACE" ? "GRACE" : "PAST_DUE";
      const canonicalPlanCode = mapLegacyPlanToCanonicalCode(row?.plan);
      const canonicalPlan = churchSubscriptionPlanConfig(canonicalPlanCode);
      try {
        const existing = await t.oneOrNone(
          `
          select
            church_id as "churchId",
            plan_code as "planCode",
            status,
            price_cents as "priceCents",
            currency,
            trial_starts_at as "trialStartsAt",
            current_period_start as "currentPeriodStart",
            current_period_end as "currentPeriodEnd",
            past_due_at as "pastDueAt",
            renewal_next_retry_at as "renewalNextRetryAt",
            renewal_last_retry_error as "renewalLastRetryError",
            grace_ends_at as "graceEndsAt",
            suspended_at as "suspendedAt",
            canceled_at as "canceledAt",
            note,
            created_at as "createdAt"
          from church_subscriptions
          where church_id = $1
          limit 1
          `,
          [churchId]
        );

        if (existing) {
          await t.none(
            `
            update church_subscriptions
            set
              status = $2,
              has_access = case
                when $2 = 'CANCELED' and current_period_end is not null and current_period_end >= now() then true
                else false
              end,
              past_due_at = case when $2 in ('PAST_DUE', 'GRACE') then coalesce(past_due_at, now()) else null end,
              grace_ends_at = case when $2 in ('PAST_DUE', 'GRACE') then coalesce(grace_ends_at, now() + ($4::int * interval '1 day')) else null end,
              suspended_at = case when $2 = 'CANCELED' then coalesce(suspended_at, now()) else suspended_at end,
              canceled_at = case when $2 = 'CANCELED' then coalesce(canceled_at, now()) else null end,
              note = coalesce($3::text, note),
              updated_at = now(),
              last_event_at = now()
            where church_id = $1
            `,
            [churchId, canonicalStatus, note, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS]
          );
        } else {
          await t.none(
            `
            insert into church_subscriptions (
              church_id, plan_code, status, has_access,
              current_period_start, current_period_end,
              past_due_at, grace_ends_at, suspended_at, canceled_at,
              provider, created_at, updated_at, last_event_at, note,
              price_cents, currency
            )
            values (
              $1, $2, $3, false,
              null, null,
              case when $3 in ('PAST_DUE', 'GRACE') then now() else null end,
              case when $3 in ('PAST_DUE', 'GRACE') then now() + ($7::int * interval '1 day') else null end,
              case when $3 = 'CANCELED' then now() else null end,
              case when $3 = 'CANCELED' then now() else null end,
              'paystack', now(), now(), now(), $4,
              $5, $6
            )
            `,
            [
              churchId,
              canonicalPlanCode,
              canonicalStatus,
              note,
              Number(row?.priceCents || canonicalPlan.priceCents),
              row?.currency || canonicalPlan.currency,
              DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS,
            ]
          );
        }
      } catch (err) {
        if (err?.code !== "42P01" && err?.code !== "42703") throw err;
      }

      return row;
    });

    if (!legacyRow) return res.status(404).json({ error: "Church not found" });
    const subscription = await resolveSuperChurchOperationsSubscription(churchId, legacyRow);
    return res.json({ ok: true, churchId, subscription, providerCancellation: providerCancellation ? { ok: true } : null });
  } catch (err) {
    if (err?.code === "42703") {
      return res.status(503).json({ error: "ChurPay Growth subscription is not available yet. Run migrations and retry." });
    }
    console.error("[super/churches/operations-subscription] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/:churchId/operations-subscription/trial", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const freeTrialMonths = resolveFreeTrialMonths(req.body);
    const grantAnchorChurchTrial = freeTrialMonths !== null;
    const result = await startChurchTrialSubscription({
      churchId,
      trialDays: DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS,
      trialMonths: freeTrialMonths,
      note: freeTrialMonths
        ? `Anchor church · ${freeTrialLabel(freeTrialMonths)} granted from Super Admin church controls`
        : "Standard 30-day trial started from Super Admin church controls",
      actorType: "SUPER",
      // Super tokens identify the actor by email and intentionally have no member UUID.
      // The general super audit records that email; subscription actor_id must stay null.
      actorId: null,
    });
    const subscription = normalizeChurchOperationsSubscriptionFromCanonical(result);
    return res.json({ ok: true, churchId, grantAnchorChurchTrial, freeTrialMonths, subscription });
  } catch (err) {
    if (err?.code === "SUBSCRIPTION_NOT_READY" || err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "ChurPay Growth subscription is not available yet. Run migrations and retry." });
    }
    console.error("[super/churches/trial] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// Branch pricing (founder 2026-09-26): what a church should pay with its extra branches, and — by the owner's hand —
// moving a card subscriber onto that amount from its next renewal. Invoices carry the branch line by themselves.
router.get("/churches/:churchId/branch-price", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    return res.json({ ok: true, ...(await branchPriceCheck(churchId)) });
  } catch (err) {
    console.error("[super/branch-price] check error", err?.message || err);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/:churchId/branch-price/apply", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const result = await applyBranchPriceToCardSubscription(churchId, { actor: superAdminEmail(req) });
    await recordSuperAudit(req, { action: "subscription.branch_price_applied", targetType: "church_subscription", targetId: churchId, churchId, metadata: result });
    return res.json({ ok: true, ...result });
  } catch (err) {
    if (err?.status && err?.code) return res.status(err.status).json({ error: err.message, code: err.code });
    console.error("[super/branch-price] apply error", err?.message || err, err?.stack);
    return res.status(502).json({ error: err?.message || "Paystack could not move the subscription." });
  }
});

// Test features (founder 2026-10-27: "should not be public let them be tested by me only"): Pass it on and Sound and
// camera show only for churches the owner switches on here.
const LAB_CODES = ["PASS_IT_ON", "GEAR"];
router.get("/churches/:churchId/labs", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const rows = await db.any("select code from church_labs where church_id=$1", [churchId]).catch(() => []);
    return res.json({ codes: rows.map((r) => r.code) });
  } catch (err) {
    console.error("[super/labs] read error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Could not read the test features." });
  }
});
router.post("/churches/:churchId/labs", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const codes = (Array.isArray(req.body?.codes) ? req.body.codes : []).filter((c) => LAB_CODES.includes(c));
    await db.tx(async (t) => {
      await t.none("delete from church_labs where church_id=$1 and not (code = any($2::text[]))", [churchId, codes]);
      for (const code of codes) await t.none("insert into church_labs (church_id, code, set_by) values ($1,$2,$3) on conflict (church_id, code) do nothing", [churchId, code, superAdminEmail(req)]);
    });
    await recordSuperAudit(req, { action: "labs.set", targetType: "church_labs", targetId: churchId, churchId, metadata: { codes } });
    return res.json({ ok: true, codes });
  } catch (err) {
    console.error("[super/labs] save error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Could not save the test features." });
  }
});

// Purchase add-on (founder 2026-10-27: R199 a month or R1 990 a year on Growth; included on Church+). The owner switches it
// on or off; a church asks for it from Money › Purchase.
// Prices (founder 2026-10-27): whether the church keeps the old prices, promising them to a church that was quoted
// them, and a quoted Large church price (1 500+ people, from R4 999 a month) on the subscription's own override.
router.get("/churches/:churchId/price", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const { loadPricePromise, oldPriceYearUntil } = await import("./price-promise.js");
    const [promise, subscription, year] = await Promise.all([loadPricePromise(churchId), loadChurchSubscription(churchId).catch(() => null), oldPriceYearUntil(churchId).catch(() => null)]);
    const plan = subscription ? churchSubscriptionPlanConfig(subscription.planCode) : null;
    return res.json({
      promise,
      yearUntil: year?.untilAt ? year.untilAt.toISOString() : null,
      subscription: subscription ? {
        planCode: subscription.planCode, status: subscription.status, priceCents: subscription.priceCents,
        listPriceCents: plan?.priceCents || null, priceOverrideEndsAt: subscription.priceOverrideEndsAt || null, priceOverrideActive: !!subscription.priceOverrideActive,
      } : null,
    });
  } catch (err) {
    console.error("[super/price] read error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Could not read the church's price." });
  }
});
router.post("/churches/:churchId/price", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const action = String(req.body?.action || "").toUpperCase();
    const pp = await import("./price-promise.js");
    if (action === "PROMISE") {
      await pp.promiseOldPrice(churchId, { source: "OWNER", note: normalize(req.body?.note).slice(0, 500) || "Quoted the old prices", actor: superAdminEmail(req) });
    } else if (action === "YEAR") {
      const year = await pp.extendOldPriceByAYear(churchId, { actor: superAdminEmail(req), note: normalize(req.body?.note).slice(0, 300) || null });
      await recordSuperAudit(req, { action: "price.year", targetType: "church", targetId: churchId, churchId, metadata: { untilAt: year.untilAt, previousUntil: year.previousUntil, emailed: year.email?.sent ? year.email.to : null } });
      return res.json({ ok: true, untilAt: year.untilAt, untilWords: year.untilWords, email: year.email });
    } else if (action === "LARGE") {
      const priceCents = Math.round(Number(req.body?.priceRand) * 100);
      if (!Number.isFinite(priceCents) || priceCents < 499900) return res.status(400).json({ error: "A Large church price starts at R4 999 a month." });
      await setChurchSubscriptionPriceOverride({
        churchId, planCode: "CHURCH_PLUS_MONTHLY", priceCents, months: 24,
        note: normalize(req.body?.note).slice(0, 500) || `Large church price R${(priceCents / 100).toFixed(2)} a month`,
        actorType: "SUPER", actorId: null,
      });
    } else {
      return res.status(400).json({ error: "Choose what to change." });
    }
    await recordSuperAudit(req, { action: `price.${action.toLowerCase()}`, targetType: "church", targetId: churchId, churchId, metadata: { priceRand: req.body?.priceRand || null } });
    return res.json({ ok: true });
  } catch (err) {
    console.error("[super/price] save error", err?.message || err, err?.stack);
    return res.status(err?.statusCode || 500).json({ error: err?.statusCode ? err.message : "Could not save the church's price." });
  }
});
router.get("/churches/:churchId/addons/purchase", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const addon = await db.oneOrNone(
      `select status, billing, requested_at as "requestedAt", started_at as "startedAt", ended_at as "endedAt", set_by as "setBy",
              trial_ends_at as "trialEndsAt", paid_until as "paidUntil", grace_until as "graceUntil", owner_granted as "ownerGranted",
              stopped_at as "stoppedAt", stop_reason as "stopReason"
         from church_addons where church_id=$1 and code='PURCHASE'`,
      [churchId]
    ).catch(() => null);
    return res.json({ addon: addon || null });
  } catch (err) {
    console.error("[super/addons/purchase] read error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Could not read the add-on." });
  }
});
router.post("/churches/:churchId/addons/purchase", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    const on = req.body?.on === true;
    const billing = req.body?.billing === "ANNUAL" ? "ANNUAL" : "MONTHLY";
    const row = await db.one(
      `insert into church_addons (church_id, code, status, billing, started_at, ended_at, set_by, note, owner_granted, updated_at)
       values ($1, 'PURCHASE', $2, $3, case when $2 = 'ACTIVE' then now() end, case when $2 = 'ENDED' then now() end, $4, $5, $2 = 'ACTIVE', now())
       on conflict (church_id, code) do update set status = excluded.status, billing = excluded.billing, owner_granted = excluded.owner_granted,
         started_at = case when excluded.status = 'ACTIVE' then coalesce(church_addons.started_at, now()) else church_addons.started_at end,
         ended_at = case when excluded.status = 'ENDED' then now() else null end,
         set_by = excluded.set_by, note = excluded.note, updated_at = now()
       returning status, billing`,
      [churchId, on ? "ACTIVE" : "ENDED", billing, superAdminEmail(req), normalize(req.body?.note).slice(0, 500) || null]
    );
    await recordSuperAudit(req, { action: on ? "addon.purchase_on" : "addon.purchase_off", targetType: "church_addon", targetId: churchId, churchId, metadata: row });
    return res.json({ ok: true, addon: row });
  } catch (err) {
    console.error("[super/addons/purchase] save error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Could not save the add-on." });
  }
});

router.post("/churches/:churchId/operations-subscription/discount", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });

    const planCfg = churchSubscriptionPlanConfig(req.body?.planCode || "CHURCH_PLUS_MONTHLY");
    const rawPriceCents =
      typeof req.body?.priceCents !== "undefined"
        ? Number(req.body.priceCents)
        : typeof req.body?.priceRand !== "undefined"
        ? Number(req.body.priceRand) * 100
        : 49900;
    const priceCents = Math.trunc(rawPriceCents);
    if (!Number.isFinite(priceCents) || priceCents <= 0) {
      return res.status(400).json({ error: "priceCents must be a positive integer." });
    }
    const months = Math.min(Math.max(Math.trunc(Number(req.body?.months || 6)), 1), 24);
    const cycleLimit = Math.trunc(Number(req.body?.cycleLimit || months));
    const note =
      normalize(req.body?.note).slice(0, 500) ||
      `${planCfg.code} discount at R ${(priceCents / 100).toFixed(2)} for ${months} months`;

    const result = await setChurchSubscriptionPriceOverride({
      churchId,
      planCode: planCfg.code,
      priceCents,
      currency: normalize(req.body?.currency).toUpperCase() || "ZAR",
      months,
      cycleLimit: Number.isFinite(cycleLimit) && cycleLimit > 0 ? cycleLimit : months,
      note,
      actorType: "SUPER",
      actorId: null,
    });
    const subscription = normalizeChurchOperationsSubscriptionFromCanonical(result);
    return res.json({ ok: true, churchId, subscription });
  } catch (err) {
    if (err?.code === "CHURCH_NOT_FOUND") return res.status(404).json({ error: err.message || "Church not found" });
    if (err?.code === "INVALID_SUBSCRIPTION_PRICE") return res.status(400).json({ error: err.message });
    if (err?.code === "SUBSCRIPTION_NOT_READY" || err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "ChurPay subscription discounts are not available yet. Run migrations and retry." });
    }
    console.error("[super/churches/subscription-discount] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/church-onboarding", requireSuperAdmin, async (req, res) => {
  try {
    const status = normalize(req.query.status).toLowerCase();
    const search = normalize(req.query.search);
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);

    const where = ["1=1"];
    const params = [];
    let idx = 1;
    const hasOnboardingEmailVerification = await hasColumn("church_onboarding_requests", "admin_email_verified");
    const hasOnboardingAddedBy = await hasColumn("church_onboarding_requests", "added_by").catch(() => false);
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts");
    const hasOnboardingSubscriptionPlan = await hasColumn("church_onboarding_requests", "subscription_plan_code").catch(() => false);
    const hasOnboardingChurchSizeCategory = await hasColumn("church_onboarding_requests", "church_size_category").catch(() => false);
    const hasOnboardingLaunchFunds = await hasColumn("church_onboarding_requests", "launch_funds").catch(() => false);
    const hasBankProofFreshnessConfirmed = await hasColumn(
      "church_onboarding_requests",
      "bank_proof_freshness_confirmed_at"
    ).catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
    const hasOnboardingRepresentativeId = await hasColumn(
      "church_onboarding_requests",
      "representative_id_document"
    ).catch(() => false);
    const hasOnboardingProofOfAddress = await hasColumn(
      "church_onboarding_requests",
      "proof_of_address_document"
    ).catch(() => false);
    const hasOnboardingComplianceDocuments = hasOnboardingRepresentativeId && hasOnboardingProofOfAddress;
    const hasRepresentativeAuthorityType = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_type"
    ).catch(() => false);
    const hasRepresentativeAuthorityConfirmed = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_confirmed_at"
    ).catch(() => false);
    const hasRepresentativeAuthorizationDocument = await hasColumn(
      "church_onboarding_requests",
      "representative_authorization_document"
    ).catch(() => false);
    const hasRepresentativeAuthorityFields =
      hasRepresentativeAuthorityType &&
      hasRepresentativeAuthorityConfirmed &&
      hasRepresentativeAuthorizationDocument;
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasOnboardingNumbers = await hasColumn("church_onboarding_requests", "registration_number").catch(() => false);

    if (status && ["pending", "approved", "rejected"].includes(status)) {
      where.push(`r.verification_status = $${idx}`);
      params.push(status);
      idx++;
    }

    if (search) {
      const searchColumns = [
        "r.church_name",
        "r.admin_full_name",
        "r.admin_email",
        "r.admin_phone",
        "r.requested_join_code",
      ];
      if (hasOnboardingProfileDetails) {
        searchColumns.push(
          "r.church_contact_name",
          "r.church_contact_email",
          "r.pastor_full_name",
          "r.pastor_email"
        );
      }
      where.push(`(${searchColumns.map((column) => `coalesce(${column}, '') ilike $${idx}`).join(" or ")})`);
      params.push(`%${search}%`);
      idx++;
    }

    const countRow = await db.one(
      `select count(*)::int as count from church_onboarding_requests r where ${where.join(" and ")}`,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        r.id,
        r.church_name as "churchName",
        r.requested_join_code as "requestedJoinCode",
        ${
          hasOnboardingProfileDetails
            ? `r.church_address_line1 as "churchAddressLine1",
        r.church_address_line2 as "churchAddressLine2",
        r.church_city as "churchCity",
        r.church_province as "churchProvince",
        r.church_postal_code as "churchPostalCode",
        r.church_country as "churchCountry",
        r.church_contact_name as "churchContactName",
        r.church_contact_phone as "churchContactPhone",
        r.church_contact_email as "churchContactEmail",
        r.pastor_full_name as "pastorFullName",
        r.pastor_phone as "pastorPhone",
        r.pastor_email as "pastorEmail",`
            : `null::text as "churchAddressLine1",
        null::text as "churchAddressLine2",
        null::text as "churchCity",
        null::text as "churchProvince",
        null::text as "churchPostalCode",
        null::text as "churchCountry",
        null::text as "churchContactName",
        null::text as "churchContactPhone",
        null::text as "churchContactEmail",
        null::text as "pastorFullName",
        null::text as "pastorPhone",
        null::text as "pastorEmail",`
        }
        r.admin_full_name as "adminFullName",
        r.admin_phone as "adminPhone",
        r.admin_email as "adminEmail",
        ${
          hasOnboardingChurchSizeCategory
            ? 'r.church_size_category as "churchSizeCategory",'
            : 'null::text as "churchSizeCategory",'
        }
        ${hasOnboardingEmailVerification ? 'coalesce(r.admin_email_verified, false) as "adminEmailVerified",' : 'true as "adminEmailVerified",'}
        ${hasOnboardingEmailVerification ? 'r.admin_email_verified_at as "adminEmailVerifiedAt",' : 'null::timestamptz as "adminEmailVerifiedAt",'}
        r.verification_status as "verificationStatus",
        ${hasOnboardingAddedBy ? 'r.added_by as "addedBy",' : 'null::text as "addedBy",'}
        r.verification_note as "verificationNote",
        r.verified_by as "verifiedBy",
        r.verified_at as "verifiedAt",
        r.approved_church_id as "approvedChurchId",
        r.approved_admin_member_id as "approvedAdminMemberId",
        r.cipc_filename as "cipcFilename",
        r.cipc_mime as "cipcMime",
        octet_length(r.cipc_document) as "cipcBytes",
        ${
          hasOnboardingComplianceDocuments
            ? `r.representative_id_filename as "representativeIdFilename",
        r.representative_id_mime as "representativeIdMime",
        octet_length(r.representative_id_document) as "representativeIdBytes",
        r.proof_of_address_filename as "proofOfAddressFilename",
        r.proof_of_address_mime as "proofOfAddressMime",
        octet_length(r.proof_of_address_document) as "proofOfAddressBytes",`
            : `null::text as "representativeIdFilename",
        null::text as "representativeIdMime",
        null::int as "representativeIdBytes",
        null::text as "proofOfAddressFilename",
        null::text as "proofOfAddressMime",
        null::int as "proofOfAddressBytes",`
        }
        r.bank_confirmation_filename as "bankConfirmationFilename",
        r.bank_confirmation_mime as "bankConfirmationMime",
        octet_length(r.bank_confirmation_document) as "bankConfirmationBytes",
        ${
          hasRepresentativeAuthorityFields
            ? `r.representative_authority_type as "representativeAuthorityType",
        r.representative_authority_confirmed_at as "representativeAuthorityConfirmedAt",
        r.representative_authorization_filename as "representativeAuthorizationFilename",
        r.representative_authorization_mime as "representativeAuthorizationMime",
        octet_length(r.representative_authorization_document) as "representativeAuthorizationBytes",`
            : `null::text as "representativeAuthorityType",
        null::timestamptz as "representativeAuthorityConfirmedAt",
        null::text as "representativeAuthorizationFilename",
        null::text as "representativeAuthorizationMime",
        null::int as "representativeAuthorizationBytes",`
        }
        ${
          hasOnboardingBankAccounts
            ? `(select count(*)::int from church_onboarding_bank_accounts ba where ba.request_id = r.id) as "bankAccountsCount",
        (select ba.bank_name from church_onboarding_bank_accounts ba where ba.request_id = r.id and ba.is_primary = true order by ba.created_at asc limit 1) as "primaryBankName",
        (select right(ba.account_number, 4) from church_onboarding_bank_accounts ba where ba.request_id = r.id and ba.is_primary = true order by ba.created_at asc limit 1) as "primaryAccountLast4",
        (select ba.verification_status from church_onboarding_bank_accounts ba where ba.request_id = r.id and ba.is_primary = true order by ba.created_at asc limit 1) as "primaryBankStatus",
        (select ba.verification_error from church_onboarding_bank_accounts ba where ba.request_id = r.id and ba.is_primary = true order by ba.created_at asc limit 1) as "primaryBankError",`
            : `0 as "bankAccountsCount",
        null::text as "primaryBankName",
        null::text as "primaryAccountLast4",
        null::text as "primaryBankStatus",
        null::text as "primaryBankError",`
        }
        ${hasOnboardingNumbers ? `r.registration_number as "registrationNumber", (nullif(r.representative_id_number, '') is not null) as "hasRepresentativeIdNumber",` : `null::text as "registrationNumber", false as "hasRepresentativeIdNumber",`}
        ${
          hasOnboardingPayfastActivation
            ? `coalesce(r.payfast_connect_requested, false) as "payfastConnectRequested",
        r.payfast_connect_status as "payfastConnectStatus",
        r.payfast_connected_at as "payfastConnectedAt",`
            : `false as "payfastConnectRequested",
        null::text as "payfastConnectStatus",
        null::timestamptz as "payfastConnectedAt",`
        }
        ${
          hasBankProofFreshnessConfirmed
            ? 'r.bank_proof_freshness_confirmed_at as "bankProofFreshnessConfirmedAt",'
            : 'null::timestamptz as "bankProofFreshnessConfirmedAt",'
        }
        r.created_at as "createdAt",
        r.updated_at as "updatedAt"
      from church_onboarding_requests r
      where ${where.join(" and ")}
      order by r.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    // sign-ups waiting on the church: a document was asked for again and has not come yet
    const waitingRows = rows.length
      ? await db.manyOrNone(
          `select request_id as id, count(*)::int as waiting from church_onboarding_document_asks
           where request_id = any($1::uuid[]) and received_at is null and replaced_at is null and expires_at > now() group by request_id`,
          [rows.map((row) => row.id)]
        ).catch(() => [])
      : [];
    const waitingBy = new Map(waitingRows.map((w) => [String(w.id), w.waiting]));
    return res.json({
      requests: rows.map((row) => ({
        ...row,
        documentsWaiting: waitingBy.get(String(row.id)) || 0,
        churchSizeCategory: normalizeOnboardingChurchSizeCategory(row.churchSizeCategory),
        churchSizeCategoryLabel: onboardingChurchSizeCategoryLabel(row.churchSizeCategory),
        // what approval will ask, worked out ahead so the list says "Ready to approve" or what is left
        readiness: onboardingReadiness(row, Number(row.bankAccountsCount) > 0 ? [{ isPrimary: true, verificationStatus: row.primaryBankStatus, verificationError: row.primaryBankError }] : []),
      })),
      meta: {
        limit,
        offset,
        count: Number(countRow.count || 0),
        returned: rows.length,
      },
    });
  } catch (err) {
    console.error("[super/church-onboarding] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/church-onboarding/:requestId", requireSuperAdmin, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    const hasOnboardingEmailVerification = await hasColumn("church_onboarding_requests", "admin_email_verified");
    const hasOnboardingAddedBy = await hasColumn("church_onboarding_requests", "added_by").catch(() => false);
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts");
    const hasOnboardingSubscriptionPlan = await hasColumn(
      "church_onboarding_requests",
      "subscription_plan_code"
    ).catch(() => false);
    const hasOnboardingChurchSizeCategory = await hasColumn(
      "church_onboarding_requests",
      "church_size_category"
    ).catch(() => false);
    const hasOnboardingLaunchFunds = await hasColumn("church_onboarding_requests", "launch_funds").catch(
      () => false
    );
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasBankProofFreshnessConfirmed = await hasColumn(
      "church_onboarding_requests",
      "bank_proof_freshness_confirmed_at"
    ).catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
    const hasOnboardingRepresentativeId = await hasColumn(
      "church_onboarding_requests",
      "representative_id_document"
    ).catch(() => false);
    const hasOnboardingProofOfAddress = await hasColumn(
      "church_onboarding_requests",
      "proof_of_address_document"
    ).catch(() => false);
    const hasOnboardingComplianceDocuments = hasOnboardingRepresentativeId && hasOnboardingProofOfAddress;
    const hasRepresentativeAuthorityType = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_type"
    ).catch(() => false);
    const hasRepresentativeAuthorityConfirmed = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_confirmed_at"
    ).catch(() => false);
    const hasRepresentativeAuthorizationDocument = await hasColumn(
      "church_onboarding_requests",
      "representative_authorization_document"
    ).catch(() => false);
    const hasRepresentativeAuthorityFields =
      hasRepresentativeAuthorityType &&
      hasRepresentativeAuthorityConfirmed &&
      hasRepresentativeAuthorizationDocument;
    const hasChurchPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasChurchMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasChurchMessagingAllowanceOverride = await hasColumn(
      "churches",
      "messaging_allowance_override"
    ).catch(() => false);

    const hasOnboardingNumbersDetail = await hasColumn("church_onboarding_requests", "registration_number").catch(() => false);
    const row = await db.oneOrNone(
      `
      select
        r.id,
        r.church_name as "churchName",
        r.requested_join_code as "requestedJoinCode",
        ${
          hasOnboardingProfileDetails
            ? `r.church_address_line1 as "churchAddressLine1",
        r.church_address_line2 as "churchAddressLine2",
        r.church_city as "churchCity",
        r.church_province as "churchProvince",
        r.church_postal_code as "churchPostalCode",
        r.church_country as "churchCountry",
        r.church_contact_name as "churchContactName",
        r.church_contact_phone as "churchContactPhone",
        r.church_contact_email as "churchContactEmail",
        r.pastor_full_name as "pastorFullName",
        r.pastor_phone as "pastorPhone",
        r.pastor_email as "pastorEmail",`
            : `null::text as "churchAddressLine1",
        null::text as "churchAddressLine2",
        null::text as "churchCity",
        null::text as "churchProvince",
        null::text as "churchPostalCode",
        null::text as "churchCountry",
        null::text as "churchContactName",
        null::text as "churchContactPhone",
        null::text as "churchContactEmail",
        null::text as "pastorFullName",
        null::text as "pastorPhone",
        null::text as "pastorEmail",`
        }
        r.admin_full_name as "adminFullName",
        r.admin_phone as "adminPhone",
        r.admin_email as "adminEmail",
        ${hasOnboardingEmailVerification ? 'coalesce(r.admin_email_verified, false) as "adminEmailVerified",' : 'true as "adminEmailVerified",'}
        ${hasOnboardingEmailVerification ? 'r.admin_email_verified_at as "adminEmailVerifiedAt",' : 'null::timestamptz as "adminEmailVerifiedAt",'}
        r.verification_status as "verificationStatus",
        ${hasOnboardingAddedBy ? 'r.added_by as "addedBy",' : 'null::text as "addedBy",'}
        r.verification_note as "verificationNote",
        r.verified_by as "verifiedBy",
        r.verified_at as "verifiedAt",
        r.approved_church_id as "approvedChurchId",
        r.approved_admin_member_id as "approvedAdminMemberId",
        r.created_at as "createdAt",
        r.updated_at as "updatedAt",
        ${
          hasOnboardingSubscriptionPlan
            ? 'r.subscription_plan_code as "subscriptionPlanCode",'
            : `'GROWTH_MONTHLY'::text as "subscriptionPlanCode",`
        }
        ${
          hasOnboardingChurchSizeCategory
            ? 'r.church_size_category as "churchSizeCategory",'
            : 'null::text as "churchSizeCategory",'
        }
        ${
          hasOnboardingLaunchFunds
            ? 'r.launch_funds as "launchFunds",'
            : `'["general","tithe"]'::jsonb as "launchFunds",`
        }
        r.cipc_filename as "cipcFilename",
        r.cipc_mime as "cipcMime",
        octet_length(r.cipc_document) as "cipcBytes",
        ${
          hasOnboardingComplianceDocuments
            ? `r.representative_id_filename as "representativeIdFilename",
        r.representative_id_mime as "representativeIdMime",
        octet_length(r.representative_id_document) as "representativeIdBytes",
        r.proof_of_address_filename as "proofOfAddressFilename",
        r.proof_of_address_mime as "proofOfAddressMime",
        octet_length(r.proof_of_address_document) as "proofOfAddressBytes",`
            : `null::text as "representativeIdFilename",
        null::text as "representativeIdMime",
        null::int as "representativeIdBytes",
        null::text as "proofOfAddressFilename",
        null::text as "proofOfAddressMime",
        null::int as "proofOfAddressBytes",`
        }
        ${hasOnboardingNumbersDetail ? `r.registration_number as "registrationNumber", r.representative_id_number as "representativeIdNumberRaw",` : `null::text as "registrationNumber", null::text as "representativeIdNumberRaw",`}
        r.bank_confirmation_filename as "bankConfirmationFilename",
        r.bank_confirmation_mime as "bankConfirmationMime",
        octet_length(r.bank_confirmation_document) as "bankConfirmationBytes",
        ${
          hasRepresentativeAuthorityFields
            ? `r.representative_authority_type as "representativeAuthorityType",
        r.representative_authority_confirmed_at as "representativeAuthorityConfirmedAt",
        r.representative_authorization_filename as "representativeAuthorizationFilename",
        r.representative_authorization_mime as "representativeAuthorizationMime",
        octet_length(r.representative_authorization_document) as "representativeAuthorizationBytes",`
            : `null::text as "representativeAuthorityType",
        null::timestamptz as "representativeAuthorityConfirmedAt",
        null::text as "representativeAuthorizationFilename",
        null::text as "representativeAuthorizationMime",
        null::int as "representativeAuthorizationBytes",`
        }
        ${
          hasBankProofFreshnessConfirmed
            ? 'r.bank_proof_freshness_confirmed_at as "bankProofFreshnessConfirmedAt",'
            : 'null::timestamptz as "bankProofFreshnessConfirmedAt",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'coalesce(r.payfast_connect_requested, false) as "payfastConnectRequested",'
            : 'false as "payfastConnectRequested",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_connect_status as "payfastConnectStatus",'
            : 'null::text as "payfastConnectStatus",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_connect_error as "payfastConnectError",'
            : 'null::text as "payfastConnectError",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_connected_at as "payfastConnectedAt",'
            : 'null::timestamptz as "payfastConnectedAt",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_merchant_id as "payfastMerchantId",'
            : 'null::text as "payfastMerchantId",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_merchant_key as "payfastMerchantKeyEncrypted",'
            : 'null::text as "payfastMerchantKeyEncrypted",'
        }
        ${
          hasOnboardingPayfastActivation
            ? 'r.payfast_passphrase as "payfastPassphraseEncrypted"'
            : 'null::text as "payfastPassphraseEncrypted"'
        }
      from church_onboarding_requests r
      where r.id = $1
      `,
      [requestId]
    );

    if (!row) return res.status(404).json({ error: "Onboarding request not found" });

    const bankAccounts = hasOnboardingBankAccounts
      ? await db.manyOrNone(
          `
          select
            id,
            bank_name as "bankName",
            account_name as "accountName",
            account_number as "accountNumber",
            branch_code as "branchCode",
            account_type as "accountType",
            coalesce(is_primary, false) as "isPrimary",
            verification_status as "verificationStatus",
            verification_provider as "verificationProvider",
            verified_account_name as "verifiedAccountName",
            verified_account_number as "verifiedAccountNumber",
            verified_bank_code as "verifiedBankCode",
            verified_at as "verifiedAt",
            verification_error as "verificationError",
            created_at as "createdAt",
            updated_at as "updatedAt"
          from church_onboarding_bank_accounts
          where request_id = $1
          order by is_primary desc, created_at asc
          `,
          [requestId]
        )
      : [];
    const currentChurch = row.approvedChurchId
      ? await db.oneOrNone(
          `
          select
            c.id,
            c.name,
            c.join_code as "joinCode",
            c.address_line1 as "addressLine1",
            c.address_line2 as "addressLine2",
            c.city,
            c.province,
            c.postal_code as "postalCode",
            c.country,
            c.contact_name as "contactName",
            c.contact_phone as "contactPhone",
            c.contact_email as "contactEmail",
            c.pastor_full_name as "pastorFullName",
            c.pastor_phone as "pastorPhone",
            c.pastor_email as "pastorEmail",
            ${hasChurchPlatformFeeTier ? "coalesce(c.platform_fee_tier, 'STARTER')" : "'STARTER'"} as "platformFeeTier",
            ${hasChurchMessagingTier ? "coalesce(c.messaging_tier, 'STARTER')" : "'STARTER'"} as "messagingTier",
            ${hasChurchMessagingAllowanceOverride ? "c.messaging_allowance_override" : "null::int"} as "messagingAllowanceOverride",
            coalesce(c.active, true) as active
          from churches c
          where c.id = $1
          limit 1
          `,
          [row.approvedChurchId]
        )
      : null;
    if (currentChurch) {
      const platformFee = readPlatformFeeConfigForTier(currentChurch.platformFeeTier, process.env, {
        allowEnvOverride: false,
      });
      currentChurch.platformFeeTier = platformFee.tierCode;
      currentChurch.platformFeeTierLabel = platformFee.tierLabel;
      currentChurch.platformFeeTierDisplay = platformFee.tierDisplay;
      currentChurch.platformTier = serializePlatformTierEntitlements(platformFee.tierCode);
    }
    const currentPaystackStatus = row.approvedChurchId
      ? await getChurchPaystackStatus(row.approvedChurchId).catch((err) => ({
          storageReady: false,
          connected: false,
          error: err?.message || "Could not load Paystack status",
        }))
      : null;
    const currentAdmins = row.approvedChurchId
      ? await db.manyOrNone(
          `
          select
            m.id,
            m.full_name as "fullName",
            m.phone,
            m.email,
            m.role,
            m.updated_at as "updatedAt"
          from members m
          where m.church_id = $1 and lower(coalesce(m.role, 'member')) = 'admin'
          order by m.created_at asc
          `,
          [row.approvedChurchId]
        )
      : [];
    const currentBankAccounts =
      row.approvedChurchId && (await hasTable("church_bank_accounts").catch(() => false))
        ? await db.manyOrNone(
            `
            select
              id,
              bank_name as "bankName",
              account_name as "accountName",
              account_number as "accountNumber",
              branch_code as "branchCode",
              account_type as "accountType",
              coalesce(is_primary, false) as "isPrimary",
              updated_at as "updatedAt"
            from church_bank_accounts
            where church_id = $1
            order by is_primary desc, created_at asc
            `,
            [row.approvedChurchId]
          )
        : [];
    const request = {
      ...row,
      churchSizeCategory: normalizeOnboardingChurchSizeCategory(row.churchSizeCategory),
      churchSizeCategoryLabel: onboardingChurchSizeCategoryLabel(row.churchSizeCategory),
      payfastConnectRequested: !!row.payfastConnectRequested,
      payfastMerchantIdMasked: row.payfastMerchantId ? maskSecret(row.payfastMerchantId, { prefix: 3, suffix: 2 }) : "",
      hasPayfastMerchantKey: !!normalize(row.payfastMerchantKeyEncrypted),
      hasPayfastPassphrase: !!normalize(row.payfastPassphraseEncrypted),
      bankAccounts,
      currentChurch,
      currentPaystackStatus,
      currentAdmins,
      currentBankAccounts,
    };
    delete request.payfastMerchantKeyEncrypted;
    delete request.payfastPassphraseEncrypted;
    // the representative's ID number never leaves the server whole: the owner sees the last digits, Verify uses it
    request.hasRepresentativeIdNumber = Boolean(request.representativeIdNumberRaw);
    request.representativeIdNumberMasked = maskIdNumber(request.representativeIdNumberRaw);
    delete request.representativeIdNumberRaw;
    request.readiness = onboardingReadiness(request, bankAccounts);
    // what the church was asked to send again, newest first (the document cards show it)
    request.documentAsks = await listDocumentAsks(requestId).catch(() => []);

    return res.json({ request });
  } catch (err) {
    console.error("[super/church-onboarding] detail error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/church-onboarding/:requestId/documents/:documentType", requireSuperAdmin, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    const documentType = normalize(req.params.documentType).toLowerCase();
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    const documentColumns = {
      cipc: ["cipc_document", "cipc_filename", "cipc_mime"],
      bank: ["bank_confirmation_document", "bank_confirmation_filename", "bank_confirmation_mime"],
      "representative-id": ["representative_id_document", "representative_id_filename", "representative_id_mime"],
      "proof-of-address": ["proof_of_address_document", "proof_of_address_filename", "proof_of_address_mime"],
      "representative-authorization": [
        "representative_authorization_document",
        "representative_authorization_filename",
        "representative_authorization_mime",
      ],
      authorization: [
        "representative_authorization_document",
        "representative_authorization_filename",
        "representative_authorization_mime",
      ],
    };
    const selected = documentColumns[documentType];
    if (!selected) {
      return res.status(400).json({
        error: "documentType must be one of: cipc, bank, representative-id, proof-of-address, representative-authorization",
      });
    }

    const [selectedColumn, selectedFileName, selectedMime] = selected;
    if (!(await hasColumn("church_onboarding_requests", selectedColumn).catch(() => false))) {
      return res.status(404).json({ error: "Document not found" });
    }
    const row = await db.oneOrNone(
      `
      select ${selectedColumn} as document, ${selectedFileName} as filename, ${selectedMime} as mime
      from church_onboarding_requests
      where id = $1
      `,
      [requestId]
    );

    if (!row || !row.document) return res.status(404).json({ error: "Document not found" });
    const inlineRequested = ["1", "true", "yes"].includes(String(req.query.inline || "").toLowerCase());
    const safeFilename = String(row.filename || `${documentType}-document`).replace(/"/g, "");
    res.setHeader("Content-Type", row.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `${inlineRequested ? "inline" : "attachment"}; filename="${safeFilename}"`);
    return res.status(200).send(row.document);
  } catch (err) {
    console.error("[super/church-onboarding] document error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.put("/church-onboarding/:requestId/documents/:documentType", requireSuperOwner, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    const documentType = normalize(req.params.documentType).toLowerCase();
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    const documentColumns = {
      cipc: ["cipc_document", "cipc_filename", "cipc_mime", "cipc-document"],
      bank: ["bank_confirmation_document", "bank_confirmation_filename", "bank_confirmation_mime", "bank-confirmation"],
      "representative-id": [
        "representative_id_document",
        "representative_id_filename",
        "representative_id_mime",
        "representative-id-document",
      ],
      "proof-of-address": [
        "proof_of_address_document",
        "proof_of_address_filename",
        "proof_of_address_mime",
        "proof-of-address-document",
      ],
      "representative-authorization": [
        "representative_authorization_document",
        "representative_authorization_filename",
        "representative_authorization_mime",
        "representative-authorization-document",
      ],
      authorization: [
        "representative_authorization_document",
        "representative_authorization_filename",
        "representative_authorization_mime",
        "representative-authorization-document",
      ],
    };
    const selected = documentColumns[documentType];
    if (!selected) {
      return res.status(400).json({
        error: "documentType must be one of: cipc, bank, representative-id, proof-of-address, representative-authorization",
      });
    }
    const [documentColumn, filenameColumn, mimeColumn, fallbackName] = selected;
    if (!(await hasColumn("church_onboarding_requests", documentColumn).catch(() => false))) {
      return res.status(503).json({ error: "Onboarding compliance document upgrade in progress. Please retry shortly." });
    }

    const doc = parseUploadedDocument(req.body?.document || req.body, fallbackName);
    if (!doc) return res.status(400).json({ error: "Document payload is required" });
    if (doc?.error) return res.status(400).json({ error: doc.error });

    const result = await db.oneOrNone(
      `
      update church_onboarding_requests
      set
        ${documentColumn}=$2,
        ${filenameColumn}=$3,
        ${mimeColumn}=$4,
        updated_at=now()
      where id=$1
      returning id
      `,
      [requestId, doc.buffer, doc.filename, doc.mime]
    );
    if (!result) return res.status(404).json({ error: "Onboarding request not found" });

    return res.json({
      ok: true,
      requestId,
      documentType,
      filename: doc.filename,
      mime: doc.mime,
      bytes: doc.buffer.length,
    });
  } catch (err) {
    console.error("[super/church-onboarding] document replace error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/church-onboarding/:requestId", requireSuperOwner, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });

    const hasOnboardingEmailVerification = await hasColumn("church_onboarding_requests", "admin_email_verified").catch(
      () => false
    );
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts");
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasBankProofFreshnessConfirmed = await hasColumn(
      "church_onboarding_requests",
      "bank_proof_freshness_confirmed_at"
    ).catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
    const hasRepresentativeAuthorityType = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_type"
    ).catch(() => false);
    const hasRepresentativeAuthorityConfirmed = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_confirmed_at"
    ).catch(() => false);
    const hasRepresentativeAuthorityFields = hasRepresentativeAuthorityType && hasRepresentativeAuthorityConfirmed;

    const rawBankAccounts = req.body?.bankAccounts;
    const shouldUpdateBankAccounts = Array.isArray(rawBankAccounts);
    const shouldUpdateBankProofFreshness = typeof req.body?.bankProofFreshnessConfirmed !== "undefined";
    const shouldUpdateRepresentativeAuthority =
      typeof req.body?.representativeAuthorityType !== "undefined" ||
      typeof req.body?.representativeAuthorityConfirmed !== "undefined";
    const hasPayfastPayload =
      typeof req.body?.activatePayments !== "undefined" ||
      typeof req.body?.payfastConnectRequested !== "undefined" ||
      typeof req.body?.payfastMerchantId !== "undefined" ||
      typeof req.body?.payfastMerchantKey !== "undefined" ||
      typeof req.body?.payfastPassphrase !== "undefined";

    const result = await db.tx(async (t) => {
      const selectRequestSql = `
        select
          r.id,
          r.church_name as "churchName",
          r.requested_join_code as "requestedJoinCode",
          ${
            hasOnboardingProfileDetails
              ? `r.church_address_line1 as "churchAddressLine1",
          r.church_address_line2 as "churchAddressLine2",
          r.church_city as "churchCity",
          r.church_province as "churchProvince",
          r.church_postal_code as "churchPostalCode",
          r.church_country as "churchCountry",
          r.church_contact_name as "churchContactName",
          r.church_contact_phone as "churchContactPhone",
          r.church_contact_email as "churchContactEmail",
          r.pastor_full_name as "pastorFullName",
          r.pastor_phone as "pastorPhone",
          r.pastor_email as "pastorEmail",`
              : `null::text as "churchAddressLine1",
          null::text as "churchAddressLine2",
          null::text as "churchCity",
          null::text as "churchProvince",
          null::text as "churchPostalCode",
          null::text as "churchCountry",
          null::text as "churchContactName",
          null::text as "churchContactPhone",
          null::text as "churchContactEmail",
          null::text as "pastorFullName",
          null::text as "pastorPhone",
          null::text as "pastorEmail",`
          }
          r.admin_full_name as "adminFullName",
          r.admin_phone as "adminPhone",
          r.admin_email as "adminEmail",
          ${hasOnboardingEmailVerification ? 'coalesce(r.admin_email_verified, false) as "adminEmailVerified",' : 'true as "adminEmailVerified",'}
          ${hasOnboardingEmailVerification ? 'r.admin_email_verified_at as "adminEmailVerifiedAt",' : 'null::timestamptz as "adminEmailVerifiedAt",'}
          r.verification_status as "verificationStatus",
          r.verification_note as "verificationNote",
          r.verified_by as "verifiedBy",
          r.verified_at as "verifiedAt",
          r.approved_church_id as "approvedChurchId",
          r.approved_admin_member_id as "approvedAdminMemberId",
          r.created_at as "createdAt",
          r.updated_at as "updatedAt",
          r.cipc_filename as "cipcFilename",
          r.cipc_mime as "cipcMime",
          octet_length(r.cipc_document) as "cipcBytes",
          r.bank_confirmation_filename as "bankConfirmationFilename",
          r.bank_confirmation_mime as "bankConfirmationMime",
          octet_length(r.bank_confirmation_document) as "bankConfirmationBytes",
          ${
            hasBankProofFreshnessConfirmed
              ? 'r.bank_proof_freshness_confirmed_at as "bankProofFreshnessConfirmedAt",'
              : 'null::timestamptz as "bankProofFreshnessConfirmedAt",'
          }
          ${
            hasRepresentativeAuthorityFields
              ? `r.representative_authority_type as "representativeAuthorityType",
          r.representative_authority_confirmed_at as "representativeAuthorityConfirmedAt",`
              : `null::text as "representativeAuthorityType",
          null::timestamptz as "representativeAuthorityConfirmedAt",`
          }
          ${
            hasOnboardingPayfastActivation
              ? 'coalesce(r.payfast_connect_requested, false) as "payfastConnectRequested",'
              : 'false as "payfastConnectRequested",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_connect_status as "payfastConnectStatus",'
              : 'null::text as "payfastConnectStatus",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_connect_error as "payfastConnectError",'
              : 'null::text as "payfastConnectError",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_connected_at as "payfastConnectedAt",'
              : 'null::timestamptz as "payfastConnectedAt",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_merchant_id as "payfastMerchantId",'
              : 'null::text as "payfastMerchantId",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_merchant_key as "payfastMerchantKeyEncrypted",'
              : 'null::text as "payfastMerchantKeyEncrypted",'
          }
          ${
            hasOnboardingPayfastActivation
              ? 'r.payfast_passphrase as "payfastPassphraseEncrypted"'
              : 'null::text as "payfastPassphraseEncrypted"'
          }
        from church_onboarding_requests r
        where r.id = $1
      `;

      const current = await t.oneOrNone(
        `
        select
          id,
          church_name,
          requested_join_code,
          admin_full_name,
          admin_phone,
          admin_email,
          ${hasOnboardingEmailVerification ? "admin_email_verified," : "null::boolean as admin_email_verified,"}
          ${
            hasOnboardingPayfastActivation
              ? "coalesce(payfast_connect_requested, false) as payfast_connect_requested, payfast_merchant_id, payfast_merchant_key, payfast_passphrase"
              : "false as payfast_connect_requested, null::text as payfast_merchant_id, null::text as payfast_merchant_key, null::text as payfast_passphrase"
          }
        from church_onboarding_requests
        where id = $1
        for update
        `,
        [requestId]
      );
      if (!current) return { notFound: true };

      const updates = [];
      const params = [];
      let idx = 2;

      if (typeof req.body?.churchName !== "undefined") {
        const value = normalize(req.body.churchName);
        if (!value) throw new Error("churchName is required");
        updates.push(`church_name = $${idx++}`);
        params.push(value);
      }

      if (typeof req.body?.requestedJoinCode !== "undefined") {
        const value = normalize(req.body.requestedJoinCode).toUpperCase();
        if (!value) throw new Error("requestedJoinCode is required");
        updates.push(`requested_join_code = $${idx++}`);
        params.push(value);
      }

      const textProfileFields = [
        ["churchAddressLine1", "church_address_line1", true],
        ["churchAddressLine2", "church_address_line2", false],
        ["churchCity", "church_city", true],
        ["churchProvince", "church_province", true],
        ["churchPostalCode", "church_postal_code", false],
        ["churchCountry", "church_country", true],
        ["churchContactName", "church_contact_name", true],
        ["pastorFullName", "pastor_full_name", true],
      ];
      const phoneProfileFields = [
        ["churchContactPhone", "church_contact_phone", true],
        ["pastorPhone", "pastor_phone", true],
      ];
      const emailProfileFields = [
        ["churchContactEmail", "church_contact_email", true],
        ["pastorEmail", "pastor_email", true],
      ];

      const hasProfilePayload = [...textProfileFields, ...phoneProfileFields, ...emailProfileFields].some(
        ([key]) => typeof req.body?.[key] !== "undefined"
      );
      if (hasProfilePayload && !hasOnboardingProfileDetails) {
        throw new Error("Onboarding profile details upgrade in progress. Run migrations and retry.");
      }

      for (const [key, column, required] of textProfileFields) {
        if (typeof req.body?.[key] === "undefined") continue;
        const value = normalize(req.body[key]);
        if (required && !value) throw new Error(`${key} is required`);
        updates.push(`${column} = $${idx++}`);
        params.push(value || null);
      }
      for (const [key, column, required] of phoneProfileFields) {
        if (typeof req.body?.[key] === "undefined") continue;
        const value = normalizePhone(req.body[key]);
        if (required && !value) throw new Error(`${key} must be a valid phone number`);
        updates.push(`${column} = $${idx++}`);
        params.push(value || null);
      }
      for (const [key, column, required] of emailProfileFields) {
        if (typeof req.body?.[key] === "undefined") continue;
        const value = normalizeEmail(req.body[key]);
        if (required && !value) throw new Error(`${key} must be a valid email`);
        updates.push(`${column} = $${idx++}`);
        params.push(value || null);
      }

      if (typeof req.body?.adminFullName !== "undefined") {
        const value = normalize(req.body.adminFullName);
        if (!value) throw new Error("adminFullName is required");
        updates.push(`admin_full_name = $${idx++}`);
        params.push(value);
      }

      if (typeof req.body?.adminPhone !== "undefined") {
        const value = normalizePhone(req.body.adminPhone);
        if (!value) throw new Error("adminPhone must be a valid phone number");
        updates.push(`admin_phone = $${idx++}`);
        params.push(value);
      }

      let emailChanged = false;
      if (typeof req.body?.adminEmail !== "undefined") {
        const value = normalizeEmail(req.body.adminEmail);
        if (!value) throw new Error("adminEmail must be a valid email");
        emailChanged = value.toLowerCase() !== String(current.admin_email || "").toLowerCase();
        updates.push(`admin_email = $${idx++}`);
        params.push(value);
      }

      if (emailChanged && hasOnboardingEmailVerification) {
        updates.push(`admin_email_verified = false`);
        updates.push(`admin_email_verified_at = null`);
        updates.push(`admin_email_verification_token_hash = null`);
        updates.push(`admin_email_verification_code_hash = null`);
        updates.push(`admin_email_verification_expires_at = null`);
        updates.push(`admin_email_verification_sent_at = null`);
        updates.push(`admin_email_verification_attempts = 0`);
      }

      // the numbers on the church's papers (founder 2026-10-03): typed or corrected in the review's Edit details
      if (typeof req.body?.registrationNumber !== "undefined") {
        const reg = normalizeRegistrationNumber(req.body.registrationNumber);
        if (reg === null) throw Object.assign(new Error("Type the registration number exactly as it is on the certificate, for example 2019/123456/08 or 123-456 NPO."), { statusCode: 400 });
        updates.push(`registration_number = nullif($${idx++}, '')`);
        params.push(reg);
      }
      if (String(req.body?.representativeIdNumber || "").trim()) {
        const idNumber = normalizeSaIdNumber(req.body.representativeIdNumber);
        if (!idNumber) throw Object.assign(new Error("That ID number is not a valid South African ID. Check the 13 digits."), { statusCode: 400 });
        updates.push(`representative_id_number = $${idx++}`);
        params.push(idNumber);
      }

      if (shouldUpdateBankProofFreshness) {
        if (!hasBankProofFreshnessConfirmed) {
          throw new Error("bank proof freshness upgrade in progress. Run migrations and retry.");
        }
        const confirmed = isTruthy(req.body?.bankProofFreshnessConfirmed);
        updates.push(`bank_proof_freshness_confirmed_at = ${confirmed ? "coalesce(bank_proof_freshness_confirmed_at, now())" : "null"}`);
      }

      if (shouldUpdateRepresentativeAuthority) {
        if (!hasRepresentativeAuthorityFields) {
          throw new Error("representative authority upgrade in progress. Run migrations and retry.");
        }
        if (typeof req.body?.representativeAuthorityType !== "undefined") {
          const value = normalize(req.body.representativeAuthorityType).toLowerCase();
          if (!["listed_on_registration", "authorized_by_resolution"].includes(value)) {
            throw new Error("representativeAuthorityType must be listed_on_registration or authorized_by_resolution");
          }
          updates.push(`representative_authority_type = $${idx++}`);
          params.push(value);
        }
        if (typeof req.body?.representativeAuthorityConfirmed !== "undefined") {
          const confirmed = isTruthy(req.body?.representativeAuthorityConfirmed);
          updates.push(
            `representative_authority_confirmed_at = ${
              confirmed ? "coalesce(representative_authority_confirmed_at, now())" : "null"
            }`
          );
        }
      }

      let updatedRow = null;
      if (updates.length) {
        updatedRow = await t.one(
          `
          update church_onboarding_requests
          set
            ${updates.join(",\n            ")},
            updated_at = now()
          where id = $1
          returning id
          `,
          [requestId, ...params]
        );
        updatedRow = await t.one(selectRequestSql, [requestId]);
      } else {
        updatedRow = await t.one(selectRequestSql, [requestId]);
      }

      if (hasPayfastPayload) {
        if (!hasOnboardingPayfastActivation) {
          throw new Error("Payment activation upgrade in progress. Run migrations and retry.");
        }

        const requestedRaw =
          typeof req.body?.payfastConnectRequested !== "undefined"
            ? req.body.payfastConnectRequested
            : req.body?.activatePayments;
        const nextRequested =
          typeof requestedRaw === "undefined" ? !!current.payfast_connect_requested : isTruthy(requestedRaw);

        const merchantIdProvided = typeof req.body?.payfastMerchantId !== "undefined";
        const merchantKeyProvided = typeof req.body?.payfastMerchantKey !== "undefined";
        const passphraseProvided = typeof req.body?.payfastPassphrase !== "undefined";

        const nextMerchantId = merchantIdProvided
          ? normalize(req.body?.payfastMerchantId)
          : normalize(current.payfast_merchant_id);

        let nextMerchantKeyEncrypted = merchantKeyProvided ? "" : normalize(current.payfast_merchant_key);
        if (merchantKeyProvided) {
          const plainMerchantKey = normalize(req.body?.payfastMerchantKey);
          if (plainMerchantKey) {
            if (!hasSecretEncryptionKey()) {
              throw new Error("PAYMENT_CREDENTIAL_ENCRYPTION_KEY is missing on server");
            }
            nextMerchantKeyEncrypted = encryptSecret(plainMerchantKey);
          }
        }

        let nextPassphraseEncrypted = passphraseProvided ? "" : normalize(current.payfast_passphrase);
        if (passphraseProvided) {
          const plainPassphrase = normalize(req.body?.payfastPassphrase);
          if (plainPassphrase) {
            if (!hasSecretEncryptionKey()) {
              throw new Error("PAYMENT_CREDENTIAL_ENCRYPTION_KEY is missing on server");
            }
            nextPassphraseEncrypted = encryptSecret(plainPassphrase);
          }
        }

        if (!nextRequested) {
          await t.none(
            `
            update church_onboarding_requests
            set
              payfast_connect_requested = false,
              payfast_merchant_id = null,
              payfast_merchant_key = null,
              payfast_passphrase = null,
              payfast_connect_status = null,
              payfast_connect_error = null,
              payfast_connected_at = null,
              updated_at = now()
            where id = $1
            `,
            [requestId]
          );
        } else {
          if (!nextMerchantId || !nextMerchantKeyEncrypted) {
            throw new Error("Payment merchant ID and merchant key are required when Activate Payments is enabled");
          }
          await t.none(
            `
            update church_onboarding_requests
            set
              payfast_connect_requested = true,
              payfast_merchant_id = $2,
              payfast_merchant_key = $3,
              payfast_passphrase = nullif($4, ''),
              payfast_connect_status = 'pending',
              payfast_connect_error = null,
              payfast_connected_at = null,
              updated_at = now()
            where id = $1
            `,
            [requestId, nextMerchantId, nextMerchantKeyEncrypted, nextPassphraseEncrypted]
          );
        }

        updatedRow = await t.one(selectRequestSql, [requestId]);
      }

      if (shouldUpdateBankAccounts) {
        if (!hasOnboardingBankAccounts) {
          throw new Error("bankAccounts upgrade in progress. Run migrations and retry.");
        }

        const inputAccounts = Array.isArray(rawBankAccounts) ? rawBankAccounts : [];
        const normalized = inputAccounts
          .map((row) => ({
            bankName: normalize(row?.bankName),
            accountName: normalize(row?.accountName),
            accountNumber: normalizeAccountNumber(row?.accountNumber),
            branchCode: normalizeBranchCode(row?.branchCode),
            accountType: normalize(row?.accountType),
            isPrimary: !!row?.isPrimary,
          }))
          .filter((row) => row.bankName || row.accountName || row.accountNumber || row.branchCode || row.accountType);

        if (!normalized.length) throw new Error("At least one bank account is required");
        if (normalized.length > 5) throw new Error("A maximum of 5 bank accounts is supported");

        for (const acct of normalized) {
          if (!acct.bankName || !acct.accountName || !acct.accountNumber) {
            throw new Error("Each bank account must include bankName, accountName, and accountNumber");
          }
          const settlementNameCheck = validateChurchSettlementAccountName({
            churchName: updatedRow?.churchName || current.church_name,
            accountName: acct.accountName,
          });
          if (!settlementNameCheck.ok) {
            const err = new Error(
              settlementNameCheck.reason ||
                "Settlement account holder must clearly match the church or ministry name before bank details can be saved."
            );
            err.statusCode = 409;
            err.code = settlementNameCheck.code || "SETTLEMENT_ACCOUNT_NAME_MISMATCH";
            err.details = {
              churchName: settlementNameCheck.churchName || updatedRow?.churchName || current.church_name || null,
              accountName: settlementNameCheck.accountName || acct.accountName || null,
            };
            throw err;
          }
        }

        const primaryCount = normalized.reduce((acc, row) => acc + (row.isPrimary ? 1 : 0), 0);
        if (primaryCount > 1) throw new Error("Only one primary bank account is allowed");
        if (primaryCount === 0) normalized[0].isPrimary = true;

        await t.none(`delete from church_onboarding_bank_accounts where request_id=$1`, [requestId]);
        for (const acct of normalized) {
          await t.none(
            `
            insert into church_onboarding_bank_accounts (
              request_id,
              bank_name,
              account_name,
              account_number,
              branch_code,
              account_type,
              is_primary,
              verification_status,
              created_at,
              updated_at
            ) values ($1,$2,$3,$4,nullif($5,''),nullif($6,''),$7,'pending',now(),now())
            `,
            [
              requestId,
              acct.bankName,
              acct.accountName,
              acct.accountNumber,
              acct.branchCode || null,
              acct.accountType || null,
              !!acct.isPrimary,
            ]
          );
        }
      }

      const bankAccounts = hasOnboardingBankAccounts
        ? await t.manyOrNone(
            `
            select
              id,
              bank_name as "bankName",
              account_name as "accountName",
              account_number as "accountNumber",
              branch_code as "branchCode",
              account_type as "accountType",
              coalesce(is_primary, false) as "isPrimary",
              verification_status as "verificationStatus",
              verification_provider as "verificationProvider",
              verified_account_name as "verifiedAccountName",
              verified_account_number as "verifiedAccountNumber",
              verified_bank_code as "verifiedBankCode",
              verified_at as "verifiedAt",
              verification_error as "verificationError",
              created_at as "createdAt",
              updated_at as "updatedAt"
            from church_onboarding_bank_accounts
            where request_id = $1
            order by is_primary desc, created_at asc
            `,
            [requestId]
          )
        : [];

      const request = {
        ...updatedRow,
        payfastConnectRequested: !!updatedRow.payfastConnectRequested,
        payfastMerchantIdMasked: updatedRow.payfastMerchantId
          ? maskSecret(updatedRow.payfastMerchantId, { prefix: 3, suffix: 2 })
          : "",
        hasPayfastMerchantKey: !!normalize(updatedRow.payfastMerchantKeyEncrypted),
        hasPayfastPassphrase: !!normalize(updatedRow.payfastPassphraseEncrypted),
        bankAccounts,
      };
      delete request.payfastMerchantKeyEncrypted;
      delete request.payfastPassphraseEncrypted;

      return { request };
    });

    if (result?.notFound) return res.status(404).json({ error: "Onboarding request not found" });
    return res.json(result);
  } catch (err) {
    const message = String(err?.message || "");
    if (Number(err?.statusCode || 0) >= 400 && Number(err?.statusCode || 0) < 500) {
      return res.status(Number(err.statusCode)).json({
        error: message || "Could not update onboarding request.",
        code: err?.code || undefined,
        details: err?.details || null,
      });
    }
    if (message.toLowerCase().includes("required") || message.toLowerCase().includes("must")) {
      return res.status(400).json({ error: message });
    }
    if (message.includes("upgrade in progress")) {
      return res.status(503).json({ error: message });
    }
    if (
      message.includes("PAYFAST_CREDENTIAL_ENCRYPTION_KEY") ||
      message.includes("PAYMENT_CREDENTIAL_ENCRYPTION_KEY")
    ) {
      return res.status(500).json({ error: "Server misconfigured: payment credential encryption key missing" });
    }
    console.error("[super/church-onboarding] patch error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/church-onboarding/:requestId/bank-accounts/:bankAccountId/verify", requireSuperOwner, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    const bankAccountId = normalize(req.params.bankAccountId);
    if (!isUuid(requestId) || !isUuid(bankAccountId)) return res.status(400).json({ error: "Invalid requestId or bankAccountId" });

    const row = await db.oneOrNone(
      `
      select
        ba.id,
        ba.request_id,
        ba.bank_name,
        ba.account_name,
        ba.account_number,
        ba.branch_code,
        r.church_name
      from church_onboarding_bank_accounts ba
      join church_onboarding_requests r on r.id = ba.request_id
      where ba.id = $1 and ba.request_id = $2
      limit 1
      `,
      [bankAccountId, requestId]
    );
    if (!row) return res.status(404).json({ error: "Onboarding bank account not found" });

    const bankCode = normalize(req.body?.bankCode || row.branch_code || row.bank_name);
    if (!bankCode) {
      return res.status(400).json({
        error: "Bank code is required before this account can be verified.",
        code: "BANK_CODE_REQUIRED",
      });
    }

    // the number Paystack checks against: typed in the Verify window, or the one the church gave at sign-up
    let doc = { documentType: req.body?.documentType, documentNumber: req.body?.documentType === "businessRegistrationNumber" ? (normalizeRegistrationNumber(req.body?.documentNumber) || req.body?.documentNumber) : req.body?.documentNumber };
    if (!String(doc.documentNumber || "").trim()) {
      const numbers = await db.oneOrNone(
        `select registration_number as "registrationNumber", representative_id_number as "representativeIdNumber" from church_onboarding_requests where id = $1`,
        [requestId]
      ).catch(() => null);
      doc = onboardingDocumentFor(numbers || {}) || doc;
    }
    let resolved = null;
    let verificationStatus = "verification_failed";
    let verificationError = null;
    try {
      resolved = await resolvePaystackBankAccount({
        accountNumber: row.account_number,
        bankCode,
        accountName: row.account_name,
        accountType: row.account_type || row.bank_name,
        documentType: doc.documentType,
        documentNumber: doc.documentNumber,
      });
      const nameCheck = validateChurchSettlementAccountName({
        churchName: row.church_name,
        accountName: resolved?.accountName,
      });
      verificationStatus = nameCheck.ok ? "verified" : "name_mismatch";
      verificationError = nameCheck.ok ? null : nameCheck.reason;
    } catch (err) {
      verificationError = err?.message || "Bank account verification failed.";
      console.warn("[super/church-onboarding] Paystack bank check refused", { requestId, bankCode, documentType: doc.documentType, error: verificationError, details: err?.details || null });
      if (isPaystackBalanceError(err)) verificationError = PAYSTACK_BALANCE_MESSAGE;
    }

    const updated = await db.one(
      `
      update church_onboarding_bank_accounts
      set
        verification_status = $3,
        verification_provider = 'paystack',
        verified_account_name = nullif($4, ''),
        verified_account_number = nullif($5, ''),
        verified_bank_code = nullif($6, ''),
        verified_at = now(),
        verification_error = nullif($7, ''),
        updated_at = now()
      where id = $1 and request_id = $2
      returning
        id,
        bank_name as "bankName",
        account_name as "accountName",
        account_number as "accountNumber",
        branch_code as "branchCode",
        account_type as "accountType",
        coalesce(is_primary, false) as "isPrimary",
        verification_status as "verificationStatus",
        verification_provider as "verificationProvider",
        verified_account_name as "verifiedAccountName",
        verified_account_number as "verifiedAccountNumber",
        verified_bank_code as "verifiedBankCode",
        verified_at as "verifiedAt",
        verification_error as "verificationError",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [
        bankAccountId,
        requestId,
        verificationStatus,
        resolved?.accountName || "",
        resolved?.accountNumber || row.account_number,
        resolved?.bankCode || bankCode,
        verificationError || "",
      ]
    );

    await recordSuperAudit(req, {
      action: "ONBOARDING_BANK_ACCOUNT_VERIFIED",
      targetType: "church_onboarding_bank_account",
      targetId: bankAccountId,
      metadata: {
        requestId,
        status: verificationStatus,
        bankCode,
        verifiedAccountName: updated.verifiedAccountName || null,
        error: verificationError || null,
      },
    });

    const statusCode = verificationStatus === "verification_failed" ? 422 : verificationStatus === "name_mismatch" ? 409 : 200;
    return res.status(statusCode).json({
      ok: verificationStatus === "verified",
      status: verificationStatus,
      bankAccount: updated,
      error: verificationError || null,
    });
  } catch (err) {
    console.error("[super/church-onboarding/bank-accounts/verify] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/church-onboarding/:requestId/resend-approval", requireSuperOwner, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    const sent = await resendOnboardingApprovalEmail(requestId);
    await recordSuperAudit(req, { action: "church_onboarding.resend_approval", targetType: "church_onboarding_request", targetId: requestId, metadata: {} }).catch(() => {});
    return res.json({ ok: Boolean(sent?.ok) });
  } catch (err) {
    const code = Number(err?.statusCode || 0);
    if (code >= 400 && code < 500) return res.status(code).json({ error: err.message });
    console.error("[super/church-onboarding/resend-approval]", err?.message || err);
    return res.status(500).json({ error: "Could not send the email." });
  }
});

router.post("/church-onboarding/:requestId/approve", requireSuperAdmin, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });

    const verificationNote = normalize(req.body?.verificationNote);
    const overrideChurchName = normalize(req.body?.churchName);
    const overrideJoinCode = normalize(req.body?.joinCode).toUpperCase();
    const overrideAdminFullName = normalize(req.body?.adminFullName);
    const overrideAdminPhone = normalizePhone(req.body?.adminPhone);
    const overrideAdminEmail = normalizeEmail(req.body?.adminEmail);
    // a bank account not yet checked is checked now with the church's sign-up numbers, so Approve never stops on a
    // check nobody ran (founder 2026-10-03: "when I approve everything has already been checked")
    if (isUuid(requestId)) await autoCheckOnboardingBank(db, requestId);
    const freeTrialMonths = resolveFreeTrialMonths(req.body);
    const grantAnchorChurchTrial = freeTrialMonths !== null;
    if (grantAnchorChurchTrial && normalizeSuperRole(req.superAdmin?.superRole) !== "OWNER") {
      return res.status(403).json({ error: "Only the owner super admin can grant an Anchor church trial." });
    }
    const hasChurchActive = await hasColumn("churches", "active");
    const hasOnboardingPasswordHash = await hasColumn("church_onboarding_requests", "admin_password_hash");
    const hasOnboardingEmailVerification = await hasColumn("church_onboarding_requests", "admin_email_verified");
    const hasOnboardingTerms = await hasColumn("church_onboarding_requests", "terms_version").catch(() => false);
    const hasOnboardingSubscriptionPlan = await hasColumn("church_onboarding_requests", "subscription_plan_code").catch(() => false);
    const hasOnboardingChurchSizeCategory = await hasColumn("church_onboarding_requests", "church_size_category").catch(() => false);
    const hasChurchTerms = await hasColumn("churches", "terms_version").catch(() => false);
    const hasOnboardingCookie = await hasColumn("church_onboarding_requests", "cookie_consent_version").catch(
      () => false
    );
    const hasChurchCookie = await hasColumn("churches", "cookie_consent_version").catch(() => false);
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts");
    const hasChurchBankAccounts = await hasTable("church_bank_accounts");
    const hasOnboardingLogo = await hasColumn("church_onboarding_requests", "church_logo_document").catch(() => false);
    const hasOnboardingLook = await hasColumn("church_onboarding_requests", "church_cover_data_url").catch(() => false);
    const hasOnboardingCoverFocus = await hasColumn("church_onboarding_requests", "church_cover_focus_x").catch(() => false);
    const hasOnboardingLaunchFunds = await hasColumn("church_onboarding_requests", "launch_funds").catch(() => false);
    const hasOnboardingServiceSchedule = await hasColumn(
      "church_onboarding_requests",
      "service_schedule"
    ).catch(() => false);
    const hasChurchAdminPortalSettings = await hasColumn("churches", "admin_portal_settings").catch(() => false);
    const hasChurchLogoUrl = await hasColumn("churches", "logo_url").catch(() => false);
    const hasChurchPlatformFeeTier = await hasColumn("churches", "platform_fee_tier").catch(() => false);
    const hasChurchMessagingTier = await hasColumn("churches", "messaging_tier").catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
    const hasChurchProfileDetails = await hasColumn("churches", "address_line1").catch(() => false);
    const hasBankProofFreshnessConfirmed = await hasColumn(
      "church_onboarding_requests",
      "bank_proof_freshness_confirmed_at"
    ).catch(() => false);
    const hasOnboardingRepresentativeId = await hasColumn(
      "church_onboarding_requests",
      "representative_id_document"
    ).catch(() => false);
    const hasOnboardingProofOfAddress = await hasColumn(
      "church_onboarding_requests",
      "proof_of_address_document"
    ).catch(() => false);
    const hasOnboardingComplianceDocuments = hasOnboardingRepresentativeId && hasOnboardingProofOfAddress;
    const hasRepresentativeAuthorityType = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_type"
    ).catch(() => false);
    const hasRepresentativeAuthorityConfirmed = await hasColumn(
      "church_onboarding_requests",
      "representative_authority_confirmed_at"
    ).catch(() => false);
    const hasRepresentativeAuthorizationDocument = await hasColumn(
      "church_onboarding_requests",
      "representative_authorization_document"
    ).catch(() => false);
    const hasRepresentativeAuthorityFields =
      hasRepresentativeAuthorityType &&
      hasRepresentativeAuthorityConfirmed &&
      hasRepresentativeAuthorizationDocument;
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);

    const approvalGate = (refusal) => Object.assign(new Error("approval refused"), { approvalRefusal: refusal });
    const result = await db.tx(async (t) => {
      const request = await t.oneOrNone(
        `
        select
          r.id,
          r.church_name,
          r.requested_join_code,
          r.admin_full_name,
          r.admin_phone,
          r.admin_email,
          ${hasOnboardingPasswordHash ? "r.admin_password_hash" : "null::text as admin_password_hash"},
          ${hasOnboardingEmailVerification ? "coalesce(r.admin_email_verified, false) as admin_email_verified" : "true as admin_email_verified"},
          ${
            hasOnboardingSubscriptionPlan
              ? "r.subscription_plan_code,"
              : "'GROWTH_MONTHLY'::text as subscription_plan_code,"
          }
          ${
            hasOnboardingChurchSizeCategory
              ? "r.church_size_category,"
              : "null::text as church_size_category,"
          }
          ${hasOnboardingTerms ? "r.terms_accepted_at, r.terms_version," : "null::timestamptz as terms_accepted_at, null::int as terms_version,"}
          ${
            hasOnboardingCookie
              ? "r.cookie_consent_at, r.cookie_consent_version,"
              : "null::timestamptz as cookie_consent_at, null::int as cookie_consent_version,"
          }
          ${
            hasOnboardingPayfastActivation
              ? "coalesce(r.payfast_connect_requested, false) as payfast_connect_requested, r.payfast_merchant_id, r.payfast_merchant_key, r.payfast_passphrase,"
              : "false as payfast_connect_requested, null::text as payfast_merchant_id, null::text as payfast_merchant_key, null::text as payfast_passphrase,"
          }
          ${
            hasOnboardingLogo
              ? "r.church_logo_document, r.church_logo_filename, r.church_logo_mime,"
              : "null::bytea as church_logo_document, null::text as church_logo_filename, null::text as church_logo_mime,"
          }
          ${hasOnboardingLook ? "r.church_cover_data_url, r.welcome_line," : "null::text as church_cover_data_url, null::text as welcome_line,"}
          ${hasOnboardingCoverFocus ? "r.church_cover_focus_x, r.church_cover_focus_y," : "null::smallint as church_cover_focus_x, null::smallint as church_cover_focus_y,"}
          ${
            hasOnboardingLaunchFunds
              ? "r.launch_funds,"
              : `'["general","tithe"]'::jsonb as launch_funds,`
          }
          ${
            hasOnboardingServiceSchedule
              ? "r.service_schedule,"
              : "'[]'::jsonb as service_schedule,"
          }
          ${
            hasOnboardingProfileDetails
              ? `r.church_address_line1,
          r.church_address_line2,
          r.church_city,
          r.church_province,
          r.church_postal_code,
          r.church_country,
          r.church_contact_name,
          r.church_contact_phone,
          r.church_contact_email,
          r.pastor_full_name,
          r.pastor_phone,
          r.pastor_email,`
              : `null::text as church_address_line1,
          null::text as church_address_line2,
          null::text as church_city,
          null::text as church_province,
          null::text as church_postal_code,
          null::text as church_country,
          null::text as church_contact_name,
          null::text as church_contact_phone,
          null::text as church_contact_email,
          null::text as pastor_full_name,
          null::text as pastor_phone,
          null::text as pastor_email,`
          }
          ${
            hasBankProofFreshnessConfirmed
              ? "r.bank_proof_freshness_confirmed_at,"
              : "null::timestamptz as bank_proof_freshness_confirmed_at,"
          }
          ${
            hasOnboardingComplianceDocuments
              ? `octet_length(r.representative_id_document) as representative_id_bytes,
          octet_length(r.proof_of_address_document) as proof_of_address_bytes,`
              : `null::int as representative_id_bytes,
          null::int as proof_of_address_bytes,`
          }
          ${
            hasRepresentativeAuthorityFields
              ? `r.representative_authority_type,
          r.representative_authority_confirmed_at,
          octet_length(r.representative_authorization_document) as representative_authorization_bytes,`
              : `null::text as representative_authority_type,
          null::timestamptz as representative_authority_confirmed_at,
          null::int as representative_authorization_bytes,`
          }
          r.verification_status,
          r.approved_church_id,
          r.approved_admin_member_id
        from church_onboarding_requests r
        where r.id = $1
        for update
        `,
        [requestId]
      );
      if (!request) return { notFound: true };
      if (hasOnboardingEmailVerification && !request.admin_email_verified) {
        return { verificationPending: true };
      }
      if (!hasOnboardingComplianceDocuments) {
        return { complianceDocumentUpgradePending: true };
      }
      if (!Number(request.representative_id_bytes || 0) || !Number(request.proof_of_address_bytes || 0)) {
        return { complianceDocumentsPending: true };
      }
      if (!hasRepresentativeAuthorityFields) {
        return { representativeAuthorityUpgradePending: true };
      }
      if (!request.representative_authority_type || !request.representative_authority_confirmed_at) {
        return { representativeAuthorityPending: true };
      }
      if (
        request.representative_authority_type === "authorized_by_resolution" &&
        !Number(request.representative_authorization_bytes || 0)
      ) {
        return { representativeAuthorizationPending: true };
      }
      const originalStatus = String(request.verification_status || "").toLowerCase();

      if (hasOnboardingBankAccounts) {
        const onboardingBankCount = await t.one(
          `select count(*)::int as count from church_onboarding_bank_accounts where request_id = $1`,
          [requestId]
        );
        if (Number(onboardingBankCount?.count || 0) > 0 && !request.bank_proof_freshness_confirmed_at) {
          return { bankProofFreshnessPending: true };
        }
      }

      const churchName = overrideChurchName || normalize(request.church_name);
      if (!churchName) throw new Error("Church name is required to approve");

      const legacyPayfastActivationRetired = true;
      let payfastActivation = null;
      if (!legacyPayfastActivationRetired && hasOnboardingPayfastActivation && request.payfast_connect_requested) {
        const merchantId = normalize(request.payfast_merchant_id);
        let merchantKey = "";
        let passphrase = "";
        try {
          merchantKey = normalize(decryptSecret(request.payfast_merchant_key));
          passphrase = normalize(decryptSecret(request.payfast_passphrase));
        } catch (_err) {
          const failedMessage =
            "Payment credentials could not be decrypted. Confirm the server encryption key and retry.";
          await t.none(
            `
            update church_onboarding_requests
            set
              payfast_connect_status = 'failed',
              payfast_connect_error = $2,
              payfast_connected_at = null,
              updated_at = now()
            where id = $1
            `,
            [requestId, failedMessage]
          );
          return { payfastFailed: true, payfastError: failedMessage };
        }

        if (!merchantId || !merchantKey) {
          const failedMessage =
            "Payment activation is enabled but credentials are incomplete. Update merchant details and retry approval.";
          await t.none(
            `
            update church_onboarding_requests
            set
              payfast_connect_status = 'failed',
              payfast_connect_error = $2,
              payfast_connected_at = null,
              updated_at = now()
            where id = $1
            `,
            [requestId, failedMessage]
          );
          return { payfastFailed: true, payfastError: failedMessage };
        }

        const validation = await validatePaymentProviderConnection({
          merchantId,
          merchantKey,
          passphrase,
          mode: process.env.PAYFAST_MODE,
        });

        if (!validation?.ok) {
          const failedMessage = String(validation?.error || "Invalid Merchant Credentials").slice(0, 1000);
          await t.none(
            `
            update church_onboarding_requests
            set
              payfast_connect_status = 'failed',
              payfast_connect_error = $2,
              payfast_connected_at = null,
              updated_at = now()
            where id = $1
            `,
            [requestId, failedMessage]
          );
          return { payfastFailed: true, payfastError: failedMessage };
        }

        payfastActivation = { merchantId, merchantKey, passphrase };
      }

      let churchId = request.approved_church_id || null;
      let church = null;

      if (churchId) {
        church = await t.oneOrNone(
          `select id, name, join_code as "joinCode", ${hasChurchActive ? "coalesce(active, true)" : "true"} as active from churches where id = $1`,
          [churchId]
        );
      }

      if (!church) {
        const joinCode = await ensureUniqueJoinCode({
          db: t,
          churchName,
          desiredJoinCode: overrideJoinCode || request.requested_join_code || null,
          exceptRequestId: request.id,
        });
        church = hasChurchActive
          ? await t.one(
              `insert into churches (name, join_code, active) values ($1, $2, true) returning id, name, join_code as "joinCode", coalesce(active, true) as active`,
              [churchName, joinCode]
            )
          : await t.one(
              `insert into churches (name, join_code) values ($1, $2) returning id, name, join_code as "joinCode", true as active`,
              [churchName, joinCode]
            );
        churchId = church.id;
      }

      if (hasChurchTerms && hasOnboardingTerms && (request.terms_version || request.terms_accepted_at)) {
        await t.none(
          `
          update churches
          set
            terms_accepted_at = coalesce(terms_accepted_at, $2),
            terms_version = coalesce(terms_version, $3)
          where id = $1
          `,
          [churchId, request.terms_accepted_at || null, request.terms_version || null]
        );
      }

      if (hasChurchCookie && hasOnboardingCookie && (request.cookie_consent_version || request.cookie_consent_at)) {
        await t.none(
          `
          update churches
          set
            cookie_consent_at = coalesce(cookie_consent_at, $2),
            cookie_consent_version = coalesce(cookie_consent_version, $3)
          where id = $1
          `,
          [churchId, request.cookie_consent_at || null, request.cookie_consent_version || null]
        );
      }

      if (hasChurchLogoUrl) {
        const logoUrl = onboardingLogoDataUrl(request.church_logo_document, request.church_logo_mime);
        if (logoUrl) {
          await t.none(
            `
            update churches
            set logo_url = $2
            where id = $1
            `,
            [churchId, logoUrl]
          );
        }
      }

      // the cover photo and welcome line given on the sign-up form (2026-10-28)
      await applyOnboardingLook(t, churchId, { cover: request.church_cover_data_url, welcome: request.welcome_line, focus: { x: request.church_cover_focus_x, y: request.church_cover_focus_y } });

      if (hasChurchProfileDetails && hasOnboardingProfileDetails) {
        await t.none(
          `
          update churches
          set
            address_line1 = nullif($2, ''),
            address_line2 = nullif($3, ''),
            city = nullif($4, ''),
            province = nullif($5, ''),
            postal_code = nullif($6, ''),
            country = nullif($7, ''),
            contact_name = nullif($8, ''),
            contact_phone = nullif($9, ''),
            contact_email = nullif($10, ''),
            pastor_full_name = nullif($11, ''),
            pastor_phone = nullif($12, ''),
            pastor_email = nullif($13, '')
          where id = $1
          `,
          [
            churchId,
            normalize(request.church_address_line1),
            normalize(request.church_address_line2),
            normalize(request.church_city),
            normalize(request.church_province),
            normalize(request.church_postal_code),
            normalize(request.church_country) || "South Africa",
            normalize(request.church_contact_name),
            normalizePhone(request.church_contact_phone) || normalize(request.church_contact_phone),
            normalizeEmail(request.church_contact_email) || normalize(request.church_contact_email),
            normalize(request.pastor_full_name),
            normalizePhone(request.pastor_phone) || normalize(request.pastor_phone),
            normalizeEmail(request.pastor_email) || normalize(request.pastor_email),
          ]
        );
      }

      if (hasChurchAdminPortalSettings && hasOnboardingServiceSchedule) {
        await t.none(
          `
          update churches
          set
            admin_portal_settings = jsonb_set(
              coalesce(admin_portal_settings, '{}'::jsonb),
              '{serviceSchedule}',
              coalesce($2::jsonb, '[]'::jsonb),
              true
            )
          where id = $1
          `,
          [churchId, JSON.stringify(request.service_schedule || [])]
        );
      }
      // Church Life only at sign-up (founder 2026-11-23): Finance shows in the portal but is not active until the
      // church switches giving on. Read through to_jsonb so a database without the column reads it as not chosen.
      if (hasChurchAdminPortalSettings) {
        const lifeOnly = await t.oneOrNone("select to_jsonb(r)->>'church_life_only' as v from church_onboarding_requests r where r.id = $1", [request.id]);
        if (String(lifeOnly?.v || "") === "true") {
          await t.none(
            "update churches set admin_portal_settings = jsonb_set(coalesce(admin_portal_settings, '{}'::jsonb), '{churchLifeOnly}', 'true'::jsonb, true) where id = $1",
            [churchId]
          );
        }
      }

      const selectedPlatformTier = platformTierForOnboardingChurchSizeCategory(request.church_size_category);
      if (selectedPlatformTier && (hasChurchPlatformFeeTier || hasChurchMessagingTier)) {
        const updates = [];
        const updateParams = [churchId];
        let paramIndex = 2;
        if (hasChurchPlatformFeeTier) {
          updates.push(`platform_fee_tier = $${paramIndex++}`);
          updateParams.push(selectedPlatformTier);
        }
        if (hasChurchMessagingTier) {
          updates.push(`messaging_tier = $${paramIndex++}`);
          updateParams.push(selectedPlatformTier);
        }
        if (updates.length) {
          await t.none(
            `
            update churches
            set ${updates.join(", ")}
            where id = $1
            `,
            updateParams
          );
        }
      }

      await ensureLaunchFunds(t, churchId, request.launch_funds);

      const adminFullName = overrideAdminFullName || normalize(request.admin_full_name);
      const adminPhone = overrideAdminPhone || normalizePhone(request.admin_phone);
      const adminEmail = overrideAdminEmail || normalizeEmail(request.admin_email);
      let bankAccountsCopied = false;

      if (hasOnboardingBankAccounts && hasChurchBankAccounts) {
        const accounts = await t.manyOrNone(
          `
          select
            bank_name as bank_name,
            account_name as account_name,
            account_number as account_number,
            branch_code as branch_code,
            account_type as account_type,
            coalesce(is_primary, false) as is_primary,
            verification_status as verification_status,
            verification_provider as verification_provider,
            verified_account_name as verified_account_name,
            verified_account_number as verified_account_number,
            verified_bank_code as verified_bank_code,
            verified_at as verified_at,
            verification_error as verification_error
          from church_onboarding_bank_accounts
          where request_id = $1
          order by is_primary desc, created_at asc
          `,
          [requestId]
        );

        if (accounts.length) {
          const mismatch = accounts
            .map((account) =>
              validateChurchSettlementAccountName({
                churchName,
                accountName: account.account_name,
              })
            )
            .find((validation) => !validation.ok);
          if (mismatch) {
            // thrown, not returned: the church row above is already written, and a refused approval must leave nothing
            // behind (a returned refusal committed a church - Raise Tabernacle RT-00002, 2026-10-03)
            throw approvalGate({
              bankAccountNameMismatch: true,
              bankAccountNameMismatchReason: mismatch.reason,
              bankAccountNameMismatchCode: mismatch.code,
              bankAccountNameMismatchDetails: {
                churchName: mismatch.churchName || churchName,
                accountName: mismatch.accountName || null,
              },
            });
          }
          const unverified = accounts.find((account) => String(account.verification_status || "").toLowerCase() !== "verified");
          if (unverified) {
            throw approvalGate({
              bankAccountVerificationRequired: true,
              bankAccountVerificationStatus: unverified.verification_status || "pending",
              bankAccountVerificationError: unverified.verification_error || null,
            });
          }
          bankAccountsCopied = true;
          // On approval, treat onboarding-provided bank accounts as the source of truth.
          await t.none(`delete from church_bank_accounts where church_id = $1`, [churchId]);
          for (const account of accounts) {
            await t.none(
              `
              insert into church_bank_accounts (
                church_id,
                bank_name,
                account_name,
                account_number,
                branch_code,
                account_type,
                is_primary,
                verification_status,
                verification_provider,
                verified_account_name,
                verified_account_number,
                verified_bank_code,
                verified_at,
                verification_error,
                created_at,
                updated_at
              ) values (
                $1, $2, $3, $4, nullif($5, ''), nullif($6, ''), $7,
                $8, nullif($9, ''), nullif($10, ''), nullif($11, ''), nullif($12, ''), $13, nullif($14, ''),
                now(), now()
              )
              `,
              [
                churchId,
                normalize(account.bank_name),
                normalize(account.account_name),
                normalizeAccountNumber(account.account_number),
                normalizeBranchCode(account.branch_code),
                normalize(account.account_type),
                !!account.is_primary,
                normalize(account.verification_status) || "pending",
                normalize(account.verification_provider) || null,
                normalize(account.verified_account_name) || null,
                normalizeAccountNumber(account.verified_account_number) || null,
                normalize(account.verified_bank_code) || null,
                account.verified_at || null,
                normalize(account.verification_error) || null,
              ]
            );
          }
        }
      }

      if (payfastActivation) {
        await connectChurchPaymentProviderCredentials({
          churchId,
          merchantId: payfastActivation.merchantId,
          merchantKey: payfastActivation.merchantKey,
          passphrase: payfastActivation.passphrase,
        });
        await t.none(
          `
          update church_onboarding_requests
          set
            payfast_connect_status = 'connected',
            payfast_connect_error = null,
            payfast_connected_at = now(),
            updated_at = now()
          where id = $1
          `,
          [requestId]
        );
      }

      // The admin login is the church's (founder 2026-10-14: 'yes make sign up ask for church email'): the sign-up email
      // and password become a church login used by the person who signed up, who gets their own member record.
      // A request from before then, whose email is already someone's own account, keeps the old way.
      const adminResult = await createOnboardingChurchLogin(t, {
        churchId,
        churchName,
        fullName: adminFullName,
        phone: adminPhone,
        email: adminEmail,
        passwordHash: request.admin_password_hash || null,
        termsAcceptedAt: request.terms_accepted_at || null,
        termsVersion: request.terms_version || null,
      });

      // Register the pastor named in the form (unless the admin is the pastor). A failure here never blocks approval.
      let pastorResult = { status: "skipped" };
      await t.none("savepoint onboarding_pastor");
      try {
        pastorResult = await ensureOnboardingPastorMember(t, {
          churchId,
          fullName: request.pastor_full_name,
          phone: request.pastor_phone,
          email: request.pastor_email,
          adminMemberId: adminResult?.member?.id || null,
        });
        await t.none("release savepoint onboarding_pastor");
      } catch (err) {
        await t.none("rollback to savepoint onboarding_pastor");
        console.error("[super/church-onboarding] pastor not registered", err?.message || err);
        pastorResult = { status: "failed" };
      }

      const updatedRequest = await t.one(
        `
        update church_onboarding_requests
        set
          verification_status = 'approved',
          verification_note = nullif($2, ''),
          verified_by = $3,
          verified_at = now(),
          approved_church_id = $4,
          approved_admin_member_id = $5,
          updated_at = now()
        where id = $1
        returning
          id,
          verification_status as "verificationStatus",
          verification_note as "verificationNote",
          verified_by as "verifiedBy",
          verified_at as "verifiedAt",
          approved_church_id as "approvedChurchId",
          approved_admin_member_id as "approvedAdminMemberId",
          updated_at as "updatedAt"
        `,
        [requestId, verificationNote || null, req.superAdmin?.email || "super-admin", churchId, adminResult.member.id]
      );

      return {
        request: updatedRequest,
        church,
        admin: {
          ...adminResult.member,
          created: adminResult.created,
          temporaryPassword: adminResult.temporaryPassword,
        },
        pastor: pastorResult,
        meta: {
          originalStatus,
          adminEmail: adminEmail || null,
          adminFullName: adminFullName || null,
          requestedJoinCode: request.requested_join_code || null,
          churchSizeCategory: normalizeOnboardingChurchSizeCategory(request.church_size_category),
          churchSizeCategoryLabel: onboardingChurchSizeCategoryLabel(request.church_size_category),
          payfastActivationRequested: false,
          payfastConnected: !!payfastActivation,
          subscriptionPlanCode: request.subscription_plan_code || "GROWTH_MONTHLY",
          paymentsActivationRequested: bankAccountsCopied,
          paymentSetupLabel: bankAccountsCopied
            ? "Direct settlement requested"
            : "Not requested",
        },
      };
    }).catch((err) => { if (err?.approvalRefusal) return err.approvalRefusal; throw err; });

    // The pastor's profile was just made with a password nobody knows: they are emailed a link to choose their own
    // (founder 2026-11-21). After the approval is saved, and never in its way.
    if (result?.pastor?.status === "created" && result.pastor.memberId) {
      sendPastorWelcome(db, result.pastor.memberId)
        .then((r) => { if (!r.sent) console.log("[super/church-onboarding] pastor welcome not sent:", r.why); })
        .catch((err) => console.error("[super/church-onboarding] pastor welcome", err?.message || err));
    }

    if (result?.notFound) return res.status(404).json({ error: "Onboarding request not found" });
    if (result?.payfastFailed) {
      return res.status(409).json({
        error: result.payfastError || "Payment activation failed. Update credentials and retry approval.",
        code: "PAYMENT_CONNECT_FAILED",
      });
    }
    if (result?.verificationPending) {
      return res.status(409).json({
        error: "Admin email must be verified before onboarding approval",
        code: "ONBOARDING_ADMIN_EMAIL_NOT_VERIFIED",
      });
    }
    if (result?.bankProofFreshnessPending) {
      return res.status(409).json({
        error: "Bank proof freshness must be confirmed before direct settlement onboarding approval",
        code: "ONBOARDING_BANK_PROOF_FRESHNESS_REQUIRED",
      });
    }
    if (result?.complianceDocumentUpgradePending) {
      return res.status(503).json({
        error: "Onboarding compliance document upgrade in progress. Please retry shortly.",
        code: "ONBOARDING_COMPLIANCE_DOCUMENTS_UPGRADE_REQUIRED",
      });
    }
    if (result?.complianceDocumentsPending) {
      return res.status(409).json({
        error: "Representative ID and proof of address are required before onboarding approval",
        code: "ONBOARDING_COMPLIANCE_DOCUMENTS_REQUIRED",
      });
    }
    if (result?.representativeAuthorityUpgradePending) {
      return res.status(503).json({
        error: "Onboarding representative authority upgrade in progress. Please retry shortly.",
        code: "ONBOARDING_REPRESENTATIVE_AUTHORITY_UPGRADE_REQUIRED",
      });
    }
    if (result?.representativeAuthorityPending) {
      return res.status(409).json({
        error: "Representative authority confirmation is required before onboarding approval",
        code: "ONBOARDING_REPRESENTATIVE_AUTHORITY_REQUIRED",
      });
    }
    if (result?.representativeAuthorizationPending) {
      return res.status(409).json({
        error: "Representative authorization letter or church resolution is required before onboarding approval",
        code: "ONBOARDING_REPRESENTATIVE_AUTHORIZATION_REQUIRED",
      });
    }
    if (result?.bankAccountNameMismatch) {
      return res.status(409).json({
        error:
          result.bankAccountNameMismatchReason ||
          "Settlement account holder must clearly match the church or ministry name before payments can be approved.",
        code: result.bankAccountNameMismatchCode || "SETTLEMENT_ACCOUNT_NAME_MISMATCH",
        details: result.bankAccountNameMismatchDetails || null,
      });
    }
    if (result?.bankAccountVerificationRequired) {
      return res.status(409).json({
        error: "Bank account must be verified before direct settlement onboarding approval.",
        code: "BANK_ACCOUNT_VERIFICATION_REQUIRED",
        details: {
          verificationStatus: result.bankAccountVerificationStatus || "pending",
          verificationError: result.bankAccountVerificationError || null,
        },
      });
    }

    let subscriptionTrial = null;
    const approvedPlanCode = normalizeOnboardingSubscriptionPlanCode(result?.meta?.subscriptionPlanCode);
    if (result?.church?.id && approvedPlanCode !== "STARTER_FREE") {
      try {
        subscriptionTrial = await startChurchTrialSubscription({
          churchId: result.church.id,
          planCode: approvedPlanCode,
          trialDays: DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS,
          trialMonths: freeTrialMonths,
          note: freeTrialMonths
            ? `Anchor church · ${freeTrialLabel(freeTrialMonths)} granted during Super Admin approval`
            : "Standard 30-day trial started during Super Admin approval",
          actorType: "SUPER",
          actorId: null,
        });
      } catch (err) {
        if (err?.code === "SUBSCRIPTION_NOT_READY" || err?.code === "42P01" || err?.code === "42703") {
          console.warn("[super/church-onboarding] trial start skipped", err?.message || err);
        } else {
          throw err;
        }
      }
    }

    // The price (founder 2026-12-02: "an option to choose when approving"): the owner chooses the old prices for 12
    // months (a church spoken to before the prices changed) or the new prices. Without a choice, as before: a church
    // that applied before the prices changed keeps the old prices (src/price-promise.js). Prices are the owner's call.
    if (result?.church?.id) {
      const priceChoice = superAdminRole(req) === "OWNER" ? String(req.body?.priceChoice || "").toUpperCase() : "";
      await import("./price-promise.js").then((m) =>
        priceChoice === "OLD_YEAR" ? m.promiseOldPriceForAYear(result.church.id, { actor: superAdminEmail(req) })
          : priceChoice === "NEW" ? null
            : m.promiseOldPriceIfAppliedBefore(result.church.id))
        .catch((err) => console.error("[super/church-onboarding] price promise", err?.message || err));
    }

    // Connect the church to Paystack now, with the verified bank account approval has just copied onto it.
    // Outside the transaction, because this calls Paystack over the network. It never throws: if it cannot
    // connect, approval still succeeds and both portals keep saying the church cannot receive gifts yet.
    const paystackAutoConnect = await autoConnectChurchPaystackAfterApproval({
      churchId: result?.church?.id || null,
      churchName: result?.church?.name || null,
      contactEmail: result?.meta?.adminEmail || null,
    });

    let email = null;
    if (result?.meta?.originalStatus && result.meta.originalStatus !== "approved") {
      try {
        email = await sendOnboardingStatusEmailApproved({
          to: result.meta.adminEmail,
          adminFullName: result.meta.adminFullName,
          churchName: result.church?.name,
          joinCode: result.church?.joinCode,
          subscriptionPlanCode: result.meta.subscriptionPlanCode,
          paystackConnected: Boolean(paystackAutoConnect?.connected),
          requestId,
          approvedAt: result.request?.verifiedAt,
          temporaryPassword: result.admin?.temporaryPassword || null,
          trialLabel: subscriptionTrial
            ? grantAnchorChurchTrial
              ? `Anchor church · ${freeTrialLabel(freeTrialMonths)}`
              : "30-day free trial"
            : null,
          trialEndsAt: subscriptionTrial?.trialEndsAt || subscriptionTrial?.currentPeriodEnd || null,
        });
      } catch (err) {
        console.error("[super/church-onboarding] approved email failed", err?.message || err, err?.stack);
        email = { ok: false, error: "failed" };
      }
    }


    await recordSuperAudit(req, {
      action: "church_onboarding.approve",
      targetType: "church_onboarding_request",
      targetId: requestId,
      churchId: result?.church?.id || null,
      metadata: {
        churchName: result?.church?.name || null,
        adminEmail: result?.meta?.adminEmail || null,
        grantAnchorChurchTrial,
        trialMonths: freeTrialMonths,
        trialEndsAt: subscriptionTrial?.trialEndsAt || subscriptionTrial?.currentPeriodEnd || null,
        paystackConnected: paystackAutoConnect?.connected === true,
        paystackConnectReason: paystackAutoConnect?.reason || null,
      },
    });

    return res.json({ ...result, email, subscriptionTrial, paystack: paystackAutoConnect });
  } catch (err) {
    if (isMemberCapacityLimitError(err)) return memberCapacityResponse(res, err);
    if (String(err?.code || "") === "PAYFAST_CREDENTIAL_ENCRYPTION_KEY_MISSING") {
      return res.status(500).json({ error: "Server misconfigured: payment credential encryption key missing" });
    }
    if (String(err?.message || "").toLowerCase().includes("required")) {
      return res.status(400).json({ error: err.message });
    }
    console.error("[super/church-onboarding] approve error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/church-onboarding/:requestId/reject", requireSuperAdmin, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
    const verificationNote = normalize(req.body?.verificationNote || req.body?.reason);
    if (!verificationNote) return res.status(400).json({ error: "verificationNote is required when rejecting" });

    const existing = await db.oneOrNone(
      `
      select
        id,
        church_name,
        requested_join_code,
        admin_full_name,
        admin_email,
        verification_status
      from church_onboarding_requests
      where id = $1
      `,
      [requestId]
    );
    if (!existing) return res.status(404).json({ error: "Onboarding request not found" });
    const originalStatus = String(existing.verification_status || "").toLowerCase();

    const row = await db.oneOrNone(
      `
      update church_onboarding_requests
      set
        verification_status = 'rejected',
        verification_note = $2,
        verified_by = $3,
        verified_at = now(),
        updated_at = now()
      where id = $1
      returning
        id,
        verification_status as "verificationStatus",
        verification_note as "verificationNote",
        verified_by as "verifiedBy",
        verified_at as "verifiedAt",
        updated_at as "updatedAt"
      `,
      [requestId, verificationNote, req.superAdmin?.email || "super-admin"]
    );

    if (!row) return res.status(404).json({ error: "Onboarding request not found" });

    let email = null;
    if (originalStatus !== "rejected") {
      try {
        email = await sendOnboardingStatusEmailRejected({
          to: existing.admin_email,
          adminFullName: existing.admin_full_name,
          churchName: existing.church_name,
          requestedJoinCode: String(existing.requested_join_code || "").toUpperCase(),
          requestId,
          rejectedAt: row.verifiedAt,
          verificationNote,
        });
      } catch (err) {
        console.error("[super/church-onboarding] rejected email failed", err?.message || err, err?.stack);
        email = { ok: false, error: "failed" };
      }
    }

    await recordSuperAudit(req, {
      action: "church_onboarding.reject",
      targetType: "church_onboarding_request",
      targetId: requestId,
      metadata: {
        churchName: existing.church_name || null,
        adminEmail: existing.admin_email || null,
        reason: verificationNote,
      },
    });

    return res.json({ request: row, email });
  } catch (err) {
    console.error("[super/church-onboarding] reject error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.delete("/church-onboarding/:requestId", requireSuperOwner, async (req, res) => {
  try {
    const requestId = normalize(req.params.requestId);
    if (!requestId) return res.status(400).json({ error: "requestId is required" });
    if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });

    // Only allow deleting rejected requests (cleanup of spam/test). Approved requests are part of audit trail.
    const existing = await db.oneOrNone(
      `
      select id, verification_status as status
      from church_onboarding_requests
      where id = $1
      `,
      [requestId]
    );
    if (!existing) return res.status(404).json({ error: "Onboarding request not found" });

    const status = String(existing.status || "").toLowerCase();
    if (status !== "rejected") {
      return res.status(409).json({ error: "Only rejected onboarding requests can be deleted." });
    }

    // Defensive confirmation to prevent accidental deletes in the UI.
    const confirm = normalize(req.query.confirm);
    if (confirm !== requestId) {
      return res.status(400).json({ error: "Missing confirmation. Pass ?confirm=<requestId>." });
    }

    await db.none(`delete from church_onboarding_requests where id = $1 and verification_status = 'rejected'`, [
      requestId,
    ]);
    return res.json({ ok: true });
  } catch (err) {
    console.error("[super/church-onboarding] delete error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/bookings/demo", requireSuperAdmin, async (req, res) => {
  try {
    const hasMessagesTable = await hasTable("public_contact_messages");
    const hasPreferredDate = hasMessagesTable ? await hasColumn("public_contact_messages", "preferred_date") : false;
    const hasPreferredTime = hasMessagesTable ? await hasColumn("public_contact_messages", "preferred_time") : false;
    const hasBookingStatus = hasMessagesTable ? await hasColumn("public_contact_messages", "booking_status") : false;
    if (!hasMessagesTable || !hasPreferredDate || !hasPreferredTime || !hasBookingStatus) {
      return res.status(503).json({ error: "Demo booking upgrade in progress. Run migrations and retry." });
    }

    const status = normalizeDemoBookingStatus(req.query.status, "");
    const search = normalize(req.query.search);
    const from = normalize(req.query.from);
    const to = normalize(req.query.to);
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);

    if (from && !/^\d{4}-\d{2}-\d{2}$/.test(from)) {
      return res.status(400).json({ error: "from must be YYYY-MM-DD" });
    }
    if (to && !/^\d{4}-\d{2}-\d{2}$/.test(to)) {
      return res.status(400).json({ error: "to must be YYYY-MM-DD" });
    }

    const where = ["source = 'book-demo'"];
    const params = [];
    let idx = 1;

    if (status) {
      where.push(`upper(coalesce(booking_status, 'BOOKED')) = $${idx}`);
      params.push(status);
      idx += 1;
    }

    if (search) {
      where.push(
        `(coalesce(full_name, '') ilike $${idx} or coalesce(church_name, '') ilike $${idx} or coalesce(email, '') ilike $${idx} or coalesce(phone, '') ilike $${idx} or coalesce(message, '') ilike $${idx})`
      );
      params.push(`%${search}%`);
      idx += 1;
    }

    if (from) {
      where.push(`preferred_date >= $${idx}::date`);
      params.push(from);
      idx += 1;
    }

    if (to) {
      where.push(`preferred_date <= $${idx}::date`);
      params.push(to);
      idx += 1;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from public_contact_messages
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        id,
        full_name as "fullName",
        church_name as "churchName",
        email,
        phone,
        message,
        to_char(preferred_date, 'YYYY-MM-DD') as "preferredDate",
        to_char(preferred_time, 'HH24:MI') as "preferredTime",
        timezone,
        meeting_type as "meetingType",
        upper(coalesce(booking_status, 'BOOKED')) as "bookingStatus",
        created_at as "createdAt"
      from public_contact_messages
      where ${where.join(" and ")}
      order by preferred_date desc nulls last, preferred_time asc nulls last, created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    return res.json({
      bookings: rows.map((row) => {
        const details = resolveBookDemoDetails(row);
        return {
          ...row,
          preferredDate: details.preferredDate || null,
          preferredTime: details.preferredTime || null,
          timezone: details.timezone || null,
          meetingType: details.meetingType || null,
          bookingStatus: normalizeDemoBookingStatus(row?.bookingStatus, "BOOKED"),
        };
      }),
      meta: {
        limit,
        offset,
        count: Number(countRow?.count || 0),
        returned: rows.length,
      },
    });
  } catch (err) {
    console.error("[super/bookings] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/bookings/demo/:bookingId", requireSuperAdmin, async (req, res) => {
  try {
    const bookingId = normalize(req.params.bookingId);
    if (!bookingId) return res.status(400).json({ error: "bookingId is required" });
    if (!isUuid(bookingId)) return res.status(400).json({ error: "bookingId must be a valid UUID" });

    const hasMessagesTable = await hasTable("public_contact_messages");
    const hasBookingStatus = hasMessagesTable ? await hasColumn("public_contact_messages", "booking_status") : false;
    if (!hasMessagesTable || !hasBookingStatus) {
      return res.status(503).json({ error: "Demo booking upgrade in progress. Run migrations and retry." });
    }

    const status = normalizeDemoBookingStatus(req.body?.status, "");
    if (!status) {
      return res.status(400).json({ error: "status must be one of BOOKED, CONFIRMED, CANCELED" });
    }

    const row = await db.oneOrNone(
      `
      update public_contact_messages
      set booking_status = $2
      where id = $1
        and source = 'book-demo'
      returning
        id,
        full_name as "fullName",
        church_name as "churchName",
        email,
        phone,
        message,
        to_char(preferred_date, 'YYYY-MM-DD') as "preferredDate",
        to_char(preferred_time, 'HH24:MI') as "preferredTime",
        timezone,
        meeting_type as "meetingType",
        upper(coalesce(booking_status, 'BOOKED')) as "bookingStatus",
        created_at as "createdAt"
      `,
      [bookingId, status]
    );

    if (!row) return res.status(404).json({ error: "Demo booking not found" });

    const details = resolveBookDemoDetails(row);
    const normalizedStatus = normalizeDemoBookingStatus(row?.bookingStatus, "BOOKED");

    if (["CONFIRMED", "CANCELED"].includes(normalizedStatus)) {
      const recipient = normalizeEmail(row?.email);
      if (recipient) {
        try {
          const customerEmail = buildBookDemoCustomerEmail({
            mode: normalizedStatus === "CONFIRMED" ? "confirmed" : "rejected",
            fullName: row?.fullName,
            churchName: row?.churchName,
            preferredDate: details.preferredDate,
            preferredTime: details.preferredTime,
            timezone: details.timezone,
            meetingType: details.meetingType,
            notes: details.notes,
            bookingId: row?.id || "",
            webBaseUrl: normalizeWebBaseUrl(),
          });
          await sendEmail({ to: recipient, ...customerEmail });
        } catch (emailErr) {
          console.error("[super/bookings] status email failed", emailErr?.message || emailErr, emailErr?.stack);
        }
      }
    }

    await recordSuperAudit(req, {
      action: "demo_booking.update_status",
      targetType: "demo_booking",
      targetId: bookingId,
      metadata: {
        status: normalizedStatus,
        churchName: row?.churchName || null,
        email: row?.email || null,
      },
    });

    return res.json({
      ok: true,
      booking: {
        ...row,
        preferredDate: details.preferredDate || null,
        preferredTime: details.preferredTime || null,
        timezone: details.timezone || null,
        meetingType: details.meetingType || null,
        bookingStatus: normalizedStatus,
      },
    });
  } catch (err) {
    console.error("[super/bookings] patch error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/:churchId/admins/invite", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!churchId) return res.status(400).json({ error: "Church ID is required" });

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode" from churches where id = $1`,
      [churchId]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    const approvedOnboarding = await db.oneOrNone(
      `
      select id
      from church_onboarding_requests
      where approved_church_id = $1 and verification_status = 'approved'
      order by verified_at desc nulls last
      limit 1
      `,
      [churchId]
    );
    if (!approvedOnboarding) {
      return res.status(403).json({ error: "Church verification approval is required before inviting admins" });
    }

    const fullName = normalize(req.body?.fullName);
    const phone = normalizePhone(req.body?.phone);
    const email = normalizeEmail(req.body?.email);
    if (!fullName) return res.status(400).json({ error: "fullName is required" });
    if (!phone && !email) return res.status(400).json({ error: "phone or email is required" });

    const inviteResult = await db.tx(async (t) => {
      const adminResult = await createOrPromoteAdminMember(t, {
        churchId,
        fullName,
        phone,
        email,
      });
      return adminResult;
    });

    return res.status(201).json({
      admin: {
        ...inviteResult.member,
        created: inviteResult.created,
      },
      invite: {
        temporaryPassword: inviteResult.temporaryPassword,
      },
      church,
    });
  } catch (err) {
    if (isMemberCapacityLimitError(err)) return memberCapacityResponse(res, err);
    if (String(err?.message || "").toLowerCase().includes("required")) {
      return res.status(400).json({ error: err.message });
    }
    console.error("[super/church-admin-invite] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/jobs", requireSuperAdmin, async (req, res) => {
  try {
    const statusRaw = normalize(req.query.status).toUpperCase();
    const status = JOB_STATUS.has(statusRaw) ? statusRaw : "";
    const search = normalize(req.query.search);
    const churchId = normalize(req.query.churchId);
    const scope = normalize(req.query.scope).toLowerCase();
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);

    const where = ["1=1"];
    const params = [];
    let idx = 1;

    if (status) {
      where.push(`j.status = $${idx}`);
      params.push(status);
      idx += 1;
    }

    if (churchId) {
      if (!isUuid(churchId)) return res.status(400).json({ error: "churchId must be a valid UUID" });
      where.push(`j.church_id = $${idx}`);
      params.push(churchId);
      idx += 1;
    }

    if (scope) {
      if (["church", "churches"].includes(scope)) {
        where.push(`j.church_id is not null`);
      } else if (["churpay", "company", "platform"].includes(scope)) {
        where.push(`j.church_id is null`);
      } else {
        return res.status(400).json({ error: "scope must be church or churpay" });
      }
    }

    if (search) {
      where.push(
        `(coalesce(j.title, '') ilike $${idx} or coalesce(j.location, '') ilike $${idx} or coalesce(j.department, '') ilike $${idx} or coalesce(c.name, '') ilike $${idx})`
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
        j.status,
        j.published_at as "publishedAt",
        j.expires_at as "expiresAt",
        j.created_by as "createdBy",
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
    console.error("[super/jobs] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/jobs", requireSuperOwner, async (req, res) => {
  try {
    const title = normalize(req.body?.title);
    const description = normalize(req.body?.description);
    const churchIdRaw = normalize(req.body?.churchId);
    const churchId = churchIdRaw || null;
    const employmentType = normalizeEmploymentType(req.body?.employmentType, "FULL_TIME");
    const location = normalize(req.body?.location) || "South Africa";
    const department = normalize(req.body?.department) || null;
    const summary = normalize(req.body?.summary) || null;
    const requirements = normalize(req.body?.requirements) || null;
    const applicationUrlRaw = normalize(req.body?.applicationUrl);
    const applicationEmailRaw = normalize(req.body?.applicationEmail);
    const applicationUrl = applicationUrlRaw ? normalizeApplicationUrl(applicationUrlRaw) : "";
    const applicationEmail = applicationEmailRaw ? normalizeEmail(applicationEmailRaw) : "";
    const status = normalizeJobStatus(req.body?.status, "DRAFT");
    const expiresAtRaw = req.body?.expiresAt;
    const expiresAt = parseDateTime(expiresAtRaw);
    const publishedAtRaw = req.body?.publishedAt;
    const publishedAtInput = parseDateTime(publishedAtRaw);

    if (!title) return res.status(400).json({ error: "title is required" });
    if (!description) return res.status(400).json({ error: "description is required" });
    if (churchId && !isUuid(churchId)) return res.status(400).json({ error: "churchId must be a valid UUID" });
    if (applicationUrlRaw && !applicationUrl) return res.status(400).json({ error: "applicationUrl must be a valid http(s) URL" });
    if (applicationEmailRaw && !applicationEmail) return res.status(400).json({ error: "applicationEmail is invalid" });
    if (!applicationUrl && !applicationEmail) {
      return res.status(400).json({ error: "applicationUrl or applicationEmail is required" });
    }
    if (typeof expiresAtRaw !== "undefined" && expiresAtRaw !== null && String(expiresAtRaw).trim() !== "" && !expiresAt) {
      return res.status(400).json({ error: "expiresAt must be a valid date/time" });
    }
    if (typeof publishedAtRaw !== "undefined" && publishedAtRaw !== null && String(publishedAtRaw).trim() !== "" && !publishedAtInput) {
      return res.status(400).json({ error: "publishedAt must be a valid date/time" });
    }

    if (churchId) {
      const church = await db.oneOrNone(`select id from churches where id = $1`, [churchId]);
      if (!church) return res.status(404).json({ error: "Church not found" });
    }

    const slug = await ensureUniqueJobSlug(title);
    const publishedAt = status === "PUBLISHED" ? publishedAtInput || new Date() : null;

    const row = await db.one(
      `
      insert into job_adverts (
        title,
        slug,
        church_id,
        employment_type,
        location,
        department,
        summary,
        description,
        requirements,
        application_url,
        application_email,
        status,
        published_at,
        expires_at,
        created_by,
        created_at,
        updated_at
      ) values (
        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,now(),now()
      )
      returning
        id,
        title,
        slug,
        church_id as "churchId",
        employment_type as "employmentType",
        location,
        department,
        summary,
        description,
        requirements,
        application_url as "applicationUrl",
        application_email as "applicationEmail",
        status,
        published_at as "publishedAt",
        expires_at as "expiresAt",
        created_by as "createdBy",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [
        title,
        slug,
        churchId,
        employmentType,
        location,
        department,
        summary,
        description,
        requirements,
        applicationUrl || null,
        applicationEmail || null,
        status,
        publishedAt,
        expiresAt,
        req.superAdmin?.email || "super-admin",
      ]
    );

    return res.status(201).json({ job: row });
  } catch (err) {
    console.error("[super/jobs] create error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/jobs/:jobId", requireSuperAdmin, async (req, res) => {
  try {
    const jobId = normalize(req.params.jobId);
    if (!isUuid(jobId)) return res.status(400).json({ error: "jobId must be a valid UUID" });

    const existing = await db.oneOrNone(
      `
      select
        id,
        title,
        slug,
        church_id as "churchId",
        employment_type as "employmentType",
        location,
        department,
        summary,
        description,
        requirements,
        application_url as "applicationUrl",
        application_email as "applicationEmail",
        status,
        published_at as "publishedAt",
        expires_at as "expiresAt"
      from job_adverts
      where id = $1
      `,
      [jobId]
    );
    if (!existing) return res.status(404).json({ error: "Job advert not found" });
    if (superAdminRole(req) !== "OWNER" && !existing.churchId) {
      return res.status(403).json({ error: "Support can only review church-submitted jobs." });
    }

    if (existing.churchId) {
      const allowedChurchJobFields = new Set(["status", "publishedAt"]);
      const suppliedFields = Object.keys(req.body || {});
      const hasDisallowedField = suppliedFields.some((field) => !allowedChurchJobFields.has(field));
      if (hasDisallowedField) {
        return res.status(403).json({ error: "Church job adverts can only be reviewed from Super. Edit them from the church admin portal." });
      }
    }

    const sets = [];
    const params = [];
    let idx = 1;

    let nextTitle = existing.title;
    let nextStatus = existing.status;
    let nextApplicationUrl = existing.applicationUrl || "";
    let nextApplicationEmail = existing.applicationEmail || "";
    let nextPublishedAt = existing.publishedAt;

    if (typeof req.body?.title !== "undefined") {
      const title = normalize(req.body.title);
      if (!title) return res.status(400).json({ error: "title is required" });
      nextTitle = title;
      const slug = await ensureUniqueJobSlug(title, jobId);
      sets.push(`title = $${idx++}`);
      params.push(title);
      sets.push(`slug = $${idx++}`);
      params.push(slug);
    }

    if (typeof req.body?.churchId !== "undefined") {
      const churchIdRaw = normalize(req.body.churchId);
      const churchId = churchIdRaw || null;
      if (churchId && !isUuid(churchId)) return res.status(400).json({ error: "churchId must be a valid UUID" });
      if (churchId) {
        const church = await db.oneOrNone(`select id from churches where id = $1`, [churchId]);
        if (!church) return res.status(404).json({ error: "Church not found" });
      }
      sets.push(`church_id = $${idx++}`);
      params.push(churchId);
    }

    if (typeof req.body?.employmentType !== "undefined") {
      const employmentType = normalizeEmploymentType(req.body.employmentType, existing.employmentType);
      sets.push(`employment_type = $${idx++}`);
      params.push(employmentType);
    }

    if (typeof req.body?.location !== "undefined") {
      const location = normalize(req.body.location) || "South Africa";
      sets.push(`location = $${idx++}`);
      params.push(location);
    }

    if (typeof req.body?.department !== "undefined") {
      const department = normalize(req.body.department) || null;
      sets.push(`department = $${idx++}`);
      params.push(department);
    }

    if (typeof req.body?.summary !== "undefined") {
      const summary = normalize(req.body.summary) || null;
      sets.push(`summary = $${idx++}`);
      params.push(summary);
    }

    if (typeof req.body?.description !== "undefined") {
      const description = normalize(req.body.description);
      if (!description) return res.status(400).json({ error: "description is required" });
      sets.push(`description = $${idx++}`);
      params.push(description);
    }

    if (typeof req.body?.requirements !== "undefined") {
      const requirements = normalize(req.body.requirements) || null;
      sets.push(`requirements = $${idx++}`);
      params.push(requirements);
    }

    if (typeof req.body?.applicationUrl !== "undefined") {
      const raw = normalize(req.body.applicationUrl);
      const applicationUrl = raw ? normalizeApplicationUrl(raw) : "";
      if (raw && !applicationUrl) return res.status(400).json({ error: "applicationUrl must be a valid http(s) URL" });
      nextApplicationUrl = applicationUrl;
      sets.push(`application_url = $${idx++}`);
      params.push(applicationUrl || null);
    }

    if (typeof req.body?.applicationEmail !== "undefined") {
      const raw = normalize(req.body.applicationEmail);
      const applicationEmail = raw ? normalizeEmail(raw) : "";
      if (raw && !applicationEmail) return res.status(400).json({ error: "applicationEmail is invalid" });
      nextApplicationEmail = applicationEmail;
      sets.push(`application_email = $${idx++}`);
      params.push(applicationEmail || null);
    }

    if (typeof req.body?.status !== "undefined") {
      const status = normalizeJobStatus(req.body.status, existing.status);
      nextStatus = status;
      sets.push(`status = $${idx++}`);
      params.push(status);
    }

    if (typeof req.body?.publishedAt !== "undefined") {
      const raw = normalize(req.body.publishedAt);
      if (!raw) {
        nextPublishedAt = null;
      } else {
        const publishedAt = parseDateTime(raw);
        if (!publishedAt) return res.status(400).json({ error: "publishedAt must be a valid date/time" });
        nextPublishedAt = publishedAt;
      }
    }

    if (typeof req.body?.expiresAt !== "undefined") {
      const raw = normalize(req.body.expiresAt);
      if (!raw) {
        sets.push(`expires_at = null`);
      } else {
        const expiresAt = parseDateTime(raw);
        if (!expiresAt) return res.status(400).json({ error: "expiresAt must be a valid date/time" });
        sets.push(`expires_at = $${idx++}`);
        params.push(expiresAt);
      }
    }

    if (nextStatus === "PUBLISHED" && !nextPublishedAt) {
      nextPublishedAt = new Date();
    }
    if (nextStatus === "DRAFT") {
      nextPublishedAt = null;
    }

    if (typeof req.body?.status !== "undefined" || typeof req.body?.publishedAt !== "undefined") {
      if (nextPublishedAt) {
        sets.push(`published_at = $${idx++}`);
        params.push(nextPublishedAt);
      } else {
        sets.push(`published_at = null`);
      }
    }

    if (!nextApplicationUrl && !nextApplicationEmail) {
      return res.status(400).json({ error: "applicationUrl or applicationEmail is required" });
    }

    if (!sets.length) return res.status(400).json({ error: "No updates supplied" });

    sets.push(`updated_at = now()`);

    const row = await db.one(
      `
      update job_adverts
      set ${sets.join(", ")}
      where id = $${idx}
      returning
        id,
        title,
        slug,
        church_id as "churchId",
        employment_type as "employmentType",
        location,
        department,
        summary,
        description,
        requirements,
        application_url as "applicationUrl",
        application_email as "applicationEmail",
        status,
        published_at as "publishedAt",
        expires_at as "expiresAt",
        created_by as "createdBy",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [...params, jobId]
    );

    await recordSuperAudit(req, {
      action: "church_job.review",
      targetType: "job_advert",
      targetId: jobId,
      churchId: row.churchId || null,
      metadata: {
        title: row.title || null,
        status: row.status || null,
      },
    });

    return res.json({ job: row });
  } catch (err) {
    console.error("[super/jobs] update error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.delete("/jobs/:jobId", requireSuperOwner, async (req, res) => {
  try {
    const jobId = normalize(req.params.jobId);
    if (!isUuid(jobId)) return res.status(400).json({ error: "jobId must be a valid UUID" });
    const deleted = await db.result(`delete from job_adverts where id = $1`, [jobId]);
    if (!deleted.rowCount) return res.status(404).json({ error: "Job advert not found" });
    return res.json({ ok: true });
  } catch (err) {
    console.error("[super/jobs] delete error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

const SUPER_PAYOUT_STATUSES = new Set(["PENDING", "SUCCESS", "FAILED", "REVERSED", "ALL"]);

function normalizeSuperPayoutStatus(value) {
  const status = String(value || "ALL").trim().toUpperCase();
  return SUPER_PAYOUT_STATUSES.has(status) ? status : "ALL";
}

function superPayoutAmount(value) {
  const num = Number(value || 0);
  return Number.isFinite(num) ? Number(num.toFixed(2)) : 0;
}

function superOptionalPayoutAmount(value) {
  if (value === null || typeof value === "undefined" || String(value).trim() === "") return null;
  const num = Number(value);
  return Number.isFinite(num) ? Number(num.toFixed(2)) : null;
}

function serializeSuperPayout(row = {}) {
  return {
    id: row.id,
    churchId: row.churchId || row.church_id,
    churchName: row.churchName || row.church_name,
    status: row.status || "UNKNOWN",
    amountZar: superPayoutAmount(row.amountZar ?? row.amount_zar),
    grossProcessedAmount: superPayoutAmount(row.grossProcessedAmount ?? row.gross_processed_amount ?? row.amountZar ?? row.amount_zar),
    providerFeeAmount: superPayoutAmount(row.providerFeeAmount ?? row.provider_fee_amount),
    platformFeeAmount: superPayoutAmount(row.platformFeeAmount ?? row.platform_fee_amount),
    netToChurchAmount: superOptionalPayoutAmount(row.netToChurchAmount ?? row.net_to_church_amount),
    settlementDate: row.settlementDate || row.settlement_date || null,
    initiatedAt: row.initiatedAt || row.initiated_at || null,
    settledAt: row.settledAt || row.settled_at || null,
    bankName: row.bankName || row.bank_name || null,
    bankAccountLast4: row.bankAccountLast4 || row.bank_account_last4 || null,
    recipientName: row.recipientName || row.recipient_name || null,
    paystackTransferCode: row.paystackTransferCode || row.paystack_transfer_code || null,
    transactionCount: Number(row.transactionCount ?? row.transaction_count ?? 0),
    failureReason: row.failureReason || row.failure_reason || null,
  };
}

/* Paystack's total_processed is the whole settlement across every subaccount; gross is this church's own gifts. */
const SUPER_PAYOUT_MONEY_SELECT = `
  coalesce(
    nullif(sum(
      case
        when coalesce(tx.church_net_amount, tx.amount, 0) > 0 and cpt.amount_share_zar is not null
          then coalesce(tx.amount_gross, tx.amount, 0) * least(1, greatest(0, cpt.amount_share_zar / coalesce(tx.church_net_amount, tx.amount, 0)))
        else coalesce(tx.amount_gross, tx.amount, 0)
      end
    ), 0),
    p.net_to_church_amount,
    p.amount_zar,
    0
  )::numeric(14,2) as "grossProcessedAmount",
  coalesce(sum(
    case
      when coalesce(tx.church_net_amount, tx.amount, 0) > 0 and cpt.amount_share_zar is not null
        then coalesce(tx.platform_fee_amount,0) * least(1, greatest(0, cpt.amount_share_zar / coalesce(tx.church_net_amount, tx.amount, 0)))
      else coalesce(tx.platform_fee_amount,0)
    end
  ), 0)::numeric(14,2) as "platformFeeAmount",
  coalesce(sum(
    case
      when coalesce(tx.church_net_amount, tx.amount, 0) > 0 and cpt.amount_share_zar is not null
        then coalesce(tx.payfast_fee_amount,0) * least(1, greatest(0, cpt.amount_share_zar / coalesce(tx.church_net_amount, tx.amount, 0)))
      else coalesce(tx.payfast_fee_amount,0)
    end
  ), 0)::numeric(14,2) as "providerFeeAmount"
`;

// Emails that bounced or were marked as spam (from the Resend webhook), one line per address, until someone marks
// the address fixed.
// Errors the platform noticed itself (error-tracking.js): the open ones, and marking one fixed.
// One person, one record (founder 2026-09-30): people who run a church (pastor, admin, staff) with a second record of
// the same name in that church, whose check-ins and gifts are then split. Demo churches never count; groups the
// church marked as different people (member_duplicate_dismissals) are left out.
router.get("/people/staff-duplicates", requireSuperAdmin, async (_req, res) => {
  try {
    const rows = await db.manyOrNone(
      `with people as (
         select m.id, m.church_id, m.full_name, lower(coalesce(m.role, 'member')) as role,
                lower(regexp_replace(btrim(m.full_name), '[[:space:]]+', ' ', 'g')) as name_key
         from members m join churches c on c.id = m.church_id
         where m.deleted_at is null and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE') and coalesce(c.is_demo, false) = false
           and length(btrim(coalesce(m.full_name, ''))) >= 3
       ), groups as (
         select church_id, name_key, count(*)::int as records, array_agg(id::text order by id::text) as ids,
                max(full_name) as full_name, bool_or(role not in ('member', 'visitor', 'child')) as has_staff,
                string_agg(distinct role, ', ') as roles
         from people group by church_id, name_key having count(*) > 1
       )
       select g.church_id as "churchId", c.name as "churchName", g.full_name as "fullName", g.records, g.roles
       from groups g join churches c on c.id = g.church_id
       where g.has_staff
         and not exists (select 1 from member_duplicate_dismissals d where d.church_id = g.church_id and d.group_key = array_to_string(g.ids, ','))
       order by c.name, g.full_name
       limit 100`
    );
    return res.json({ duplicates: rows });
  } catch (err) {
    if (err?.code === "42P01") return res.json({ duplicates: [] });
    console.error("[super/people/staff-duplicates]", err?.message || err);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/app-errors", requireSuperRole("OWNER", "SUPPORT", "STANDBY"), async (_req, res) => {
  try {
    return res.json({ errors: await listOpenAppErrors({ limit: 100 }) });
  } catch (err) {
    if (err?.code === "42P01") return res.json({ errors: [] });
    console.error("[super/app-errors] list error", err?.message || err);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/app-errors/:errorId/resolve", requireSuperAdmin, async (req, res) => {
  try {
    const errorId = String(req.params.errorId || "").trim();
    if (!isUuid(errorId)) return res.status(400).json({ error: "Invalid errorId" });
    const result = await resolveAppError({ id: errorId, resolvedBy: superAdminEmail(req) });
    if (!result) return res.status(404).json({ error: "Error not found" });
    await recordSuperAudit(req, { action: "app_error.resolve", targetType: "app_error_event", targetId: errorId, metadata: result });
    return res.json({ ok: true, ...result });
  } catch (err) {
    console.error("[super/app-errors] resolve error", err?.message || err);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/email-bounces", requireSuperAdmin, async (_req, res) => {
  try {
    return res.json({ bounces: await listOpenEmailBounces({ limit: 200 }) });
  } catch (err) {
    console.error("[super/email-bounces] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/email-bounces/:bounceId/resolve", requireSuperAdmin, async (req, res) => {
  try {
    const bounceId = String(req.params.bounceId || "").trim();
    if (!isUuid(bounceId)) return res.status(400).json({ error: "Invalid bounceId" });
    const result = await resolveEmailBounce({ id: bounceId, resolvedBy: superAdminEmail(req) });
    if (!result) return res.status(404).json({ error: "Bounce not found" });
    await recordSuperAudit(req, { action: "email_bounce.resolve", targetType: "email_bounce", targetId: bounceId, metadata: result });
    return res.json({ ok: true, ...result });
  } catch (err) {
    console.error("[super/email-bounces] resolve error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// ── Subscription invoices: churches that pay Growth or Church+ by EFT ──────────────────────────────────────────
function superInvoiceError(res, err, where) {
  if (err?.status && err?.code) return res.status(err.status).json({ error: err.message, code: err.code });
  if (err?.code === "42P01" || err?.code === "42703") return res.status(503).json({ error: "Invoices are not available yet. Run migrations and retry." });
  console.error(`[super/subscription-invoices] ${where} error`, err?.message || err, err?.stack);
  return res.status(500).json({ error: "Internal server error" });
}

// Who invoices come from and which account churches pay into. Only the owner changes the bank account.
router.get("/billing-settings", requireSuperOwner, async (_req, res) => {
  try {
    return res.json({ ok: true, settings: await loadBillingSettings() });
  } catch (err) {
    return superInvoiceError(res, err, "settings");
  }
});

router.put("/billing-settings", requireSuperOwner, async (req, res) => {
  try {
    const settings = await saveBillingSettings(req.body || {}, superAdminEmail(req));
    await recordSuperAudit(req, { action: "billing_settings.save", targetType: "platform_billing_settings", targetId: "1", metadata: { ready: settings.ready, bankName: settings.bankName, accountLast4: String(settings.bankAccountNumber || "").replace(/\s+/g, "").slice(-4) } });
    return res.json({ ok: true, settings });
  } catch (err) {
    return superInvoiceError(res, err, "settings save");
  }
});

router.get("/subscription-invoices", requireSuperOwner, async (req, res) => {
  try {
    const status = ["ISSUED", "PAID", "VOID"].includes(String(req.query.status || "").toUpperCase()) ? String(req.query.status).toUpperCase() : null;
    const churchId = isUuid(String(req.query.churchId || "")) ? String(req.query.churchId) : null;
    const [settings, invoices] = await Promise.all([loadBillingSettings(), listSubscriptionInvoices({ status, churchId, limit: 200 })]);
    return res.json({ ok: true, invoicingReady: settings.ready, invoices });
  } catch (err) {
    return superInvoiceError(res, err, "list");
  }
});

router.post("/churches/:churchId/subscription-invoices", requireSuperOwner, async (req, res) => {
  try {
    const churchId = normalize(req.params.churchId);
    if (!isUuid(churchId)) return res.status(400).json({ error: "Invalid churchId" });
    // kind PAID_CARD_PERIOD: the church already paid this period by card and wants the invoice for its books.
    const paidCardPeriod = String(req.body?.kind || "").toUpperCase() === "PAID_CARD_PERIOD";
    const { invoice, reused } = paidCardPeriod
      ? await recordCurrentCardPeriodInvoice({ churchId, actorType: "SUPER", actor: superAdminEmail(req) })
      : await issueSubscriptionInvoice({ churchId, planCode: req.body?.planCode || null, actorType: "SUPER", actor: superAdminEmail(req) });
    await recordSuperAudit(req, { action: "subscription_invoice.issue", targetType: "church_subscription_invoice", targetId: invoice.id, churchId, metadata: { invoiceNumber: invoice.invoiceNumber, planCode: invoice.planCode, amountCents: invoice.amountCents, reused } });
    return res.status(reused ? 200 : 201).json({ ok: true, reused, invoice, pdfUrl: subscriptionInvoicePdfUrl(invoice) });
  } catch (err) {
    return superInvoiceError(res, err, "issue");
  }
});

router.get("/subscription-invoices/:invoiceId/pdf", requireSuperAdmin, async (req, res) => {
  try {
    const invoiceId = normalize(req.params.invoiceId);
    if (!isUuid(invoiceId)) return res.status(400).json({ error: "Invalid invoiceId" });
    const invoice = await getSubscriptionInvoice(invoiceId);
    if (!invoice) return res.status(404).json({ error: "Invoice not found" });
    const pdf = await buildSubscriptionInvoicePdf(invoice);
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Content-Disposition", `inline; filename="churpay-invoice-${invoice.invoiceNumber}.pdf"`);
    return res.send(pdf);
  } catch (err) {
    return superInvoiceError(res, err, "pdf");
  }
});

// The money is in Churpay's account: close the invoice and extend the church's plan.
router.post("/subscription-invoices/:invoiceId/mark-paid", requireMoneyApprover, async (req, res) => {
  try {
    const invoiceId = normalize(req.params.invoiceId);
    if (!isUuid(invoiceId)) return res.status(400).json({ error: "Invalid invoiceId" });
    const amountRand = req.body?.amountRand;
    const inv = await db.oneOrNone(`select amount_cents as "amountCents", invoice_number as "invoiceNumber", church_id as "churchId" from church_subscription_invoices where id = $1`, [invoiceId]);
    if (!inv) return res.status(404).json({ error: "Invoice not found" });
    const gate = await delegatedApproval(db, req, { amountCents: inv.amountCents, what: `Invoice ${inv.invoiceNumber} marked paid`, targetType: "church_subscription_invoice", targetId: invoiceId, detail: `Reference: ${normalize(req.body?.reference) || "none"}.` });
    if (!gate.ok) return res.status(gate.status).json({ error: gate.error });
    const result = await markSubscriptionInvoicePaid({
      id: invoiceId,
      amountCents: amountRand === undefined || amountRand === null || amountRand === "" ? null : Math.round(Number(amountRand) * 100),
      method: req.body?.method,
      reference: req.body?.reference,
      note: req.body?.note,
      paidAt: req.body?.paidAt || null,
      actor: superAdminEmail(req),
    });
    await recordSuperAudit(req, { action: "subscription_invoice.mark_paid", targetType: "church_subscription_invoice", targetId: invoiceId, churchId: result.invoice.churchId, metadata: { invoiceNumber: result.invoice.invoiceNumber, paidAmountCents: result.invoice.paidAmountCents, method: result.invoice.paidMethod, reference: result.invoice.paidReference } });
    return res.json({ ok: true, ...result });
  } catch (err) {
    return superInvoiceError(res, err, "mark paid");
  }
});

// Email the invoice to the church's admins and contact address.
router.post("/subscription-invoices/:invoiceId/send", requireSuperOwner, async (req, res) => {
  try {
    const invoiceId = normalize(req.params.invoiceId);
    if (!isUuid(invoiceId)) return res.status(400).json({ error: "Invalid invoiceId" });
    const result = await sendSubscriptionInvoiceEmail({ invoiceId, actor: superAdminEmail(req) });
    await recordSuperAudit(req, { action: "subscription_invoice.send", targetType: "church_subscription_invoice", targetId: invoiceId, churchId: result.invoice.churchId, metadata: { invoiceNumber: result.invoice.invoiceNumber, recipients: result.recipients.length } });
    return res.json({ ok: true, ...result });
  } catch (err) {
    return superInvoiceError(res, err, "send");
  }
});

router.post("/subscription-invoices/:invoiceId/void", requireMoneyApprover, async (req, res) => {
  try {
    const invoiceId = normalize(req.params.invoiceId);
    if (!isUuid(invoiceId)) return res.status(400).json({ error: "Invalid invoiceId" });
    const inv = await db.oneOrNone(`select amount_cents as "amountCents", invoice_number as "invoiceNumber" from church_subscription_invoices where id = $1`, [invoiceId]);
    if (!inv) return res.status(404).json({ error: "Invoice not found" });
    const gate = await delegatedApproval(db, req, { amountCents: inv.amountCents, what: `Invoice ${inv.invoiceNumber} written off`, targetType: "church_subscription_invoice", targetId: invoiceId, detail: `Reason: ${normalize(req.body?.reason) || "none"}.` });
    if (!gate.ok) return res.status(gate.status).json({ error: gate.error });
    const invoice = await voidSubscriptionInvoice({ id: invoiceId, reason: normalize(req.body?.reason), actor: superAdminEmail(req) });
    await recordSuperAudit(req, { action: "subscription_invoice.void", targetType: "church_subscription_invoice", targetId: invoiceId, churchId: invoice.churchId, metadata: { invoiceNumber: invoice.invoiceNumber } });
    return res.json({ ok: true, invoice });
  } catch (err) {
    return superInvoiceError(res, err, "void");
  }
});

// Send a payout's notice again, as it stands now: for the church whose first one bounced.
router.post("/payouts/:payoutId/resend-notice", requireSuperAdmin, async (req, res) => {
  try {
    const payoutId = String(req.params.payoutId || "").trim();
    if (!isUuid(payoutId)) return res.status(400).json({ error: "Invalid payoutId" });
    const payout = await db.oneOrNone("select * from church_payouts where id = $1", [payoutId]);
    if (!payout) return res.status(404).json({ error: "Payout not found" });
    const church = await db.oneOrNone("select id, name, payout_email_recipients from churches where id = $1", [payout.church_id]);
    if (!church) return res.status(404).json({ error: "Church not found" });
    const recipients = await resolvePayoutRecipients(church);
    if (!recipients.length) return res.status(409).json({ error: "This church has no payout email address" });
    const status = normalize(payout.status).toUpperCase();
    const send = status === "SUCCESS" ? sendPayoutSuccessEmail : status === "FAILED" || status === "REVERSED" ? sendPayoutFailedEmail : sendPayoutInitiatedEmail;
    const results = await send({ church, payout, recipients });
    const delivered = results.filter((item) => item?.ok && item.provider !== "log").length;
    await recordSuperAudit(req, {
      action: "payout.resend_notice",
      targetType: "church_payout",
      targetId: payoutId,
      churchId: church.id,
      metadata: { recipients, status, delivered },
    });
    if (!delivered) return res.status(502).json({ error: "The email provider did not accept the notice" });
    return res.json({ ok: true, recipients, status });
  } catch (err) {
    console.error("[super/payouts] resend notice error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// A failed payout whose money reached the church inside a later, bigger payout: Churpay only links the two by itself
// when the amounts are the same, because guessing could hide money that never arrived. The owner says so here.
router.post("/payouts/:payoutId/paid-later", requireSuperOwner, async (req, res) => {
  try {
    const payoutId = String(req.params.payoutId || "").trim();
    if (!isUuid(payoutId)) return res.status(400).json({ error: "Invalid payoutId" });
    const payout = await db.oneOrNone(
      "update church_payouts set status='REPLACED', updated_at=now() where id=$1 and status in ('FAILED','REVERSED') returning id, church_id, net_to_church_amount",
      [payoutId]
    );
    if (!payout) return res.status(409).json({ error: "Only a payout that did not go through can be marked as paid later" });
    await recordSuperAudit(req, {
      action: "payout.marked_paid_later",
      targetType: "church_payout",
      targetId: payoutId,
      churchId: payout.church_id,
      metadata: { amount: Number(payout.net_to_church_amount || 0) },
    });
    return res.json({ ok: true });
  } catch (err) {
    console.error("[super/payouts] paid later error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/payouts/anomalies", requireSuperAdmin, async (_req, res) => {
  try {
    const overdue = await db.any(
      `
      select
        p.id,
        p.church_id as "churchId",
        c.name as "churchName",
        p.status,
        p.amount_zar as "amountZar",
        ${SUPER_PAYOUT_MONEY_SELECT},
        p.net_to_church_amount as "netToChurchAmount",
        p.settlement_date as "settlementDate",
        p.initiated_at as "initiatedAt",
        p.settled_at as "settledAt",
        p.bank_name as "bankName",
        p.bank_account_last4 as "bankAccountLast4",
        p.recipient_name as "recipientName",
        p.paystack_transfer_code as "paystackTransferCode",
        p.failure_reason as "failureReason",
        count(cpt.id)::int as "transactionCount"
      from church_payouts p
      join churches c on c.id = p.church_id
      left join church_payout_transactions cpt on cpt.payout_id = p.id
      left join transactions tx on tx.id = cpt.transaction_id
      where p.status = 'PENDING'
        and coalesce(p.settlement_date, p.created_at::date) < (now()::date - interval '3 days')::date
      group by p.id, c.name
      order by coalesce(p.settlement_date, p.created_at::date) asc
      limit 100
      `
    );
    const failed = await db.any(
      `
      select
        p.id,
        p.church_id as "churchId",
        c.name as "churchName",
        p.status,
        p.amount_zar as "amountZar",
        ${SUPER_PAYOUT_MONEY_SELECT},
        p.net_to_church_amount as "netToChurchAmount",
        p.settlement_date as "settlementDate",
        p.initiated_at as "initiatedAt",
        p.settled_at as "settledAt",
        p.bank_name as "bankName",
        p.bank_account_last4 as "bankAccountLast4",
        p.recipient_name as "recipientName",
        p.paystack_transfer_code as "paystackTransferCode",
        p.failure_reason as "failureReason",
        count(cpt.id)::int as "transactionCount"
      from church_payouts p
      join churches c on c.id = p.church_id
      left join church_payout_transactions cpt on cpt.payout_id = p.id
      left join transactions tx on tx.id = cpt.transaction_id
      where p.status in ('FAILED','REVERSED')
        and p.updated_at >= now() - interval '7 days'
      group by p.id, c.name
      order by p.updated_at desc
      limit 100
      `
    );
    const drift = await db.any(
      `
      select
        p.id,
        p.church_id as "churchId",
        c.name as "churchName",
        p.status,
        p.amount_zar as "amountZar",
        ${SUPER_PAYOUT_MONEY_SELECT},
        p.net_to_church_amount as "netToChurchAmount",
        p.settlement_date as "settlementDate",
        p.initiated_at as "initiatedAt",
        p.settled_at as "settledAt",
        p.bank_name as "bankName",
        p.bank_account_last4 as "bankAccountLast4",
        p.recipient_name as "recipientName",
        p.paystack_transfer_code as "paystackTransferCode",
        p.failure_reason as "failureReason",
        count(cpt.id)::int as "transactionCount",
        abs(coalesce(sum(cpt.amount_share_zar),0) - p.net_to_church_amount)::numeric(14,2) as "driftAmountZar"
      from church_payouts p
      join churches c on c.id = p.church_id
      left join church_payout_transactions cpt on cpt.payout_id = p.id
      left join transactions tx on tx.id = cpt.transaction_id
      where p.status = 'SUCCESS'
        and p.settled_at is not null
        and p.net_to_church_amount is not null
      group by p.id, c.name
      having abs(coalesce(sum(cpt.amount_share_zar),0) - p.net_to_church_amount) > 1
      order by "driftAmountZar" desc
      limit 100
      `
    );

    return res.json({
      overdue: overdue.map(serializeSuperPayout),
      failed: failed.map(serializeSuperPayout),
      drift: drift.map((row) => ({ ...serializeSuperPayout(row), driftAmountZar: Number(row.driftAmountZar || 0) })),
    });
  } catch (err) {
    console.error("[super/payouts/anomalies] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/payouts", requireSuperAdmin, supportFocus("churchId", "churchSearch"), async (req, res) => {
  try {
    const status = normalizeSuperPayoutStatus(req.query.status);
    const churchSearch = typeof req.query.churchSearch === "string" ? req.query.churchSearch.trim() : "";
    const from = parseDate(req.query.from, false);
    const to = parseDate(req.query.to, true);
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 500);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const where = ["p.status <> 'REPLACED'"]; // failed, then paid again as another payout in this list
    const params = [];
    let idx = 1;

    if (status !== "ALL") {
      where.push(`p.status = $${idx}`);
      params.push(status);
      idx += 1;
    }
    if (churchSearch) {
      where.push(`c.name ilike $${idx}`);
      params.push(`%${churchSearch}%`);
      idx += 1;
    }
    if (from) {
      where.push(`coalesce(p.settlement_date::timestamptz, p.created_at) >= $${idx}`);
      params.push(from);
      idx += 1;
    }
    if (to) {
      where.push(`coalesce(p.settlement_date::timestamptz, p.created_at) <= $${idx}`);
      params.push(to);
      idx += 1;
    }

    const rows = await db.any(
      `
      select
        p.id,
        p.church_id as "churchId",
        c.name as "churchName",
        p.status,
        p.amount_zar as "amountZar",
        ${SUPER_PAYOUT_MONEY_SELECT},
        p.net_to_church_amount as "netToChurchAmount",
        p.settlement_date as "settlementDate",
        p.initiated_at as "initiatedAt",
        p.settled_at as "settledAt",
        p.bank_name as "bankName",
        p.bank_account_last4 as "bankAccountLast4",
        p.recipient_name as "recipientName",
        p.paystack_transfer_code as "paystackTransferCode",
        p.failure_reason as "failureReason",
        count(cpt.id)::int as "transactionCount"
      from church_payouts p
      join churches c on c.id = p.church_id
      left join church_payout_transactions cpt on cpt.payout_id = p.id
      left join transactions tx on tx.id = cpt.transaction_id
      where ${where.join(" and ")}
      group by p.id, c.name
      order by coalesce(p.settlement_date, p.created_at::date) desc, p.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );
    const countRow = await db.one(
      `
      select count(*)::int as count
      from church_payouts p
      join churches c on c.id = p.church_id
      where ${where.join(" and ")}
      `,
      params
    );
    const summaryRows = await db.any(
      `
      select status, count(*)::int as count, coalesce(sum(net_to_church_amount),0)::numeric(14,2) as total
      from church_payouts
      where date_trunc('month', coalesce(settlement_date::timestamptz, created_at)) = date_trunc('month', now())
      group by status
      `
    );
    const summary = { settled: { count: 0, totalZar: 0 }, pending: { count: 0, totalZar: 0 }, byStatus: {} };
    for (const row of summaryRows) {
      const totalZar = Number(Number(row.total || 0).toFixed(2));
      summary.byStatus[row.status] = { count: Number(row.count || 0), totalZar };
      if (row.status === "SUCCESS") summary.settled = { count: Number(row.count || 0), totalZar };
      if (row.status === "PENDING") summary.pending = { count: Number(row.count || 0), totalZar };
    }

    // card machine payouts (paid by WAPPoint) sit in the same list, under the same filters
    const cardEvery = await listCardPayouts(db, { limit: 100 }).catch(() => []);
    const cardAll = offset === 0 && (status === "ALL" || status === "SUCCESS" || status === "PENDING") ? cardEvery : [];
    // the page's figures count WAPPoint too: payouts still on their way to the bank, and card gifts not paid out yet
    const cardOnWay = cardEvery.filter((p) => cardPayoutStatus(p.paidOn) === "PENDING");
    if (cardOnWay.length) {
      summary.pending = {
        count: summary.pending.count + cardOnWay.length,
        totalZar: Math.round((summary.pending.totalZar + cardOnWay.reduce((a, p) => a + p.net, 0)) * 100) / 100,
      };
    }
    const cardWaiting = await cardGiftsWaiting(db).catch(() => ({ count: 0, total: 0 }));
    const dayKey = (d) => (d ? new Date(d).toISOString().slice(0, 10) : null);
    const search = churchSearch.toLowerCase();
    const cardRows = cardAll.filter((p) => (!search || String(p.churchName || "").toLowerCase().includes(search))
      && (!from || p.paidOn >= dayKey(from)) && (!to || p.paidOn <= dayKey(to)) && (status === "ALL" || cardPayoutStatus(p.paidOn) === status));
    return res.json({
      payouts: mergePayoutRows(rows.map(serializeSuperPayout), cardRows.map(cardPayoutRow)),
      summary,
      cardWaiting,
      meta: { limit, offset, count: Number(countRow.count || 0) + cardRows.length, returned: rows.length + cardRows.length },
    });
  } catch (err) {
    console.error("[super/payouts] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/transactions", requireSuperAdmin, supportFocus("churchId", "search"), async (req, res) => {
  try {
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : null;
    const fundId = typeof req.query.fundId === "string" && req.query.fundId.trim() ? req.query.fundId.trim() : null;
    const provider = typeof req.query.provider === "string" && req.query.provider.trim() ? req.query.provider.trim() : null;
    const statusParam = typeof req.query.status === "string" && req.query.status.trim() ? req.query.status.trim() : "PAID";
    const status = String(statusParam).toUpperCase() === "ALL" ? null : statusParam;
    const source = typeof req.query.source === "string" && req.query.source.trim() ? req.query.source.trim() : null;
    const search = typeof req.query.search === "string" ? req.query.search.trim() : "";
    const from = parseDate(req.query.from, false);
    const to = parseDate(req.query.to, true);
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);

    const { where, params: filterParams, nextParamIndex } = buildTransactionFilter({
      churchId,
      fundId,
      provider,
      status,
      source,
      search,
      from,
      to,
    });

    const params = [...filterParams, limit, offset];
    const rows = await db.manyOrNone(
      `
      select
        t.id,
        t.reference,
        t.amount,
        coalesce(t.platform_fee_amount,0)::numeric(12,2) as "platformFeeAmount",
        coalesce(t.amount_gross, t.amount)::numeric(12,2) as "amountGross",
        coalesce(t.superadmin_cut_amount,0)::numeric(12,2) as "superadminCutAmount",
        t.channel,
        t.provider,
        t.provider_payment_id as "providerPaymentId",
        ${TX_STATUS_EXPR} as status,
        ${TX_REFUND_JSON_SQL} as refund,
        ${TX_REFUND_JSON_SQL}->>'status' as "refundStatus",
        case when coalesce(${TX_REFUND_JSON_SQL}->>'amount', '') ~ '^[0-9]+(\\.[0-9]+)?$'
          then (${TX_REFUND_JSON_SQL}->>'amount')::numeric(12,2)
          else null
        end as "refundAmount",
        pi.service_date as "serviceDate",
        t.created_at as "createdAt",
        c.id as "churchId",
        c.name as "churchName",
        f.id as "fundId",
        ${TX_FUND_CODE_DISPLAY_SQL} as "fundCode",
        ${TX_FUND_NAME_DISPLAY_SQL} as "fundName",
        coalesce(pi.payer_name, pi.member_name) as "memberName",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_phone, pi.member_phone) end as "memberPhone",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_email, null) end as "memberEmail",
        coalesce(pi.payer_type, 'member') as "payerType",
        ${PI_SOURCE_TEXT_SQL} as "paymentSource",
        pi.on_behalf_of_member_id as "onBehalfOfMemberId",
        ob.full_name as "onBehalfOfMemberName",
        ob.phone as "onBehalfOfMemberPhone",
        ob.email as "onBehalfOfMemberEmail"
      from transactions t
      join churches c on c.id = t.church_id
      join funds f on f.id = t.fund_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      left join members ob on ob.id = pi.on_behalf_of_member_id
      where ${where.join(" and ")}
      order by t.created_at desc
      limit $${nextParamIndex} offset $${nextParamIndex + 1}
      `,
      params
    );

    const countRow = await db.one(
      `
      select count(*)::int as count
      from transactions t
      join churches c on c.id = t.church_id
      join funds f on f.id = t.fund_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      where ${where.join(" and ")}
      `,
      filterParams
    );

    res.json({
      transactions: rows,
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    console.error("[super/transactions] list error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/transactions/:id/refund", requireSuperOwner, async (req, res) => {
  const transactionId = String(req.params.id || "").trim();
  const reason = String(req.body?.reason || "").trim();
  const amount =
    req.body?.amount === undefined || req.body?.amount === null || req.body?.amount === ""
      ? null
      : req.body.amount;
  try {
    const result = await requestTransactionRefund({
      transactionId,
      amount,
      reason,
      actor: {
        email: superAdminEmail(req),
        role: superAdminRole(req) || "OWNER",
        source: "super_owner",
      },
    });
    await recordSuperAudit(req, {
      action: result.manualFollowUp ? "refund.follow_up_required" : "refund.execute",
      targetType: "transaction",
      targetId: result.transactionId || transactionId,
      churchId: result.churchId || null,
      metadata: {
        amount: result.amount,
        currency: result.currency,
        reason,
        paymentIntentId: result.paymentIntentId,
        refundId: result.refundId,
        refundReference: result.refundReference,
        provider: result.provider,
        status: result.status,
        skipped: Boolean(result.skipped),
        manualFollowUp: Boolean(result.manualFollowUp),
      },
    });
    return res.status(result.manualFollowUp ? 202 : 200).json({
      ok: result.ok,
      refund: result,
      manualFollowUp: Boolean(result.manualFollowUp),
      skipped: Boolean(result.skipped),
    });
  } catch (err) {
    await recordSuperAudit(req, {
      action: "refund.execute_failed",
      targetType: "transaction",
      targetId: transactionId,
      metadata: {
        amount,
        reason,
        error: err?.message || "Internal server error",
        code: err?.code || "refund_failed",
      },
    });
    const statusCode = Number(err?.statusCode || err?.status || 500);
    if (statusCode >= 500) {
      console.error("[super/transactions/refund] error", err?.message || err, err?.stack);
    }
    return res.status(statusCode >= 400 && statusCode < 600 ? statusCode : 500).json({
      error: err?.message || "Internal server error",
      code: err?.code || "refund_failed",
    });
  }
});

router.post("/transactions/:id/refund-request", requireSuperAdmin, async (req, res) => {
  const transactionId = String(req.params.id || "").trim();
  const reason = String(req.body?.reason || "").trim();
  const amount =
    req.body?.amount === undefined || req.body?.amount === null || req.body?.amount === ""
      ? null
      : req.body.amount;
  try {
    const result = await recordTransactionRefundRequest({
      transactionId,
      amount,
      reason,
      actor: {
        email: superAdminEmail(req),
        role: superAdminRole(req) || "SUPPORT",
        source: "super_support",
      },
    });
    await recordSuperAudit(req, {
      action: "refund.request",
      targetType: "transaction",
      targetId: result.transactionId || transactionId,
      churchId: result.churchId || null,
      metadata: {
        amount: result.amount,
        currency: result.currency,
        reason,
        paymentIntentId: result.paymentIntentId,
        status: result.status,
        skipped: Boolean(result.skipped),
      },
    });
    return res.json({
      ok: true,
      refund: result,
      skipped: Boolean(result.skipped),
    });
  } catch (err) {
    await recordSuperAudit(req, {
      action: "refund.request_failed",
      targetType: "transaction",
      targetId: transactionId,
      metadata: {
        amount,
        reason,
        error: err?.message || "Internal server error",
        code: err?.code || "refund_request_failed",
      },
    });
    const statusCode = Number(err?.statusCode || err?.status || 500);
    if (statusCode >= 500) {
      console.error("[super/transactions/refund-request] error", err?.message || err, err?.stack);
    }
    return res.status(statusCode >= 400 && statusCode < 600 ? statusCode : 500).json({
      error: err?.message || "Internal server error",
      code: err?.code || "refund_request_failed",
    });
  }
});

router.get("/tickets", requireSuperAdmin, async (req, res) => {
  try {
    const statusParam = typeof req.query.status === "string" ? req.query.status.trim().toUpperCase() : "";
    const status = statusParam && statusParam !== "ALL" ? normalizeSupportTicketStatus(statusParam, "") : "";
    const priorityParam = typeof req.query.priority === "string" ? req.query.priority.trim().toUpperCase() : "";
    const priority = priorityParam && priorityParam !== "ALL" ? normalizeSupportTicketPriority(priorityParam, "") : "";
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : "";
    const assigneeEmail = isTruthy(req.query.mine)
      ? superAdminEmail(req)
      : normalizeEmail(req.query.assigneeEmail || "");
    const search = typeof req.query.search === "string" ? req.query.search.trim() : "";
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    if (churchId && !isUuid(churchId)) {
      return res.status(400).json({ error: "Invalid church id.", code: "invalid_church_id" });
    }

    const where = ["1=1"];
    const params = [];
    let idx = 1;
    if (status) {
      where.push(`t.status = $${idx}`);
      params.push(status);
      idx++;
    }
    if (priority) {
      where.push(`t.priority = $${idx}`);
      params.push(priority);
      idx++;
    }
    if (churchId) {
      where.push(`t.church_id = $${idx}::uuid`);
      params.push(churchId);
      idx++;
    }
    if (assigneeEmail) {
      where.push(`lower(coalesce(t.assignee_email, '')) = $${idx}`);
      params.push(assigneeEmail);
      idx++;
    }
    if (search) {
      where.push(`(t.subject ilike $${idx} or t.body ilike $${idx} or coalesce(c.name, '') ilike $${idx})`);
      params.push(`%${search}%`);
      idx++;
    }

    const rows = await db.manyOrNone(
      `
        select
          t.id,
          t.church_id as "churchId",
          c.name as "churchName",
          t.subject,
          t.body,
          t.status,
          t.priority,
          t.assignee_email as "assigneeEmail",
          t.created_by as "createdBy",
          t.source,
          t.created_at as "createdAt",
          t.updated_at as "updatedAt",
          t.first_response_at as "firstResponseAt",
          t.church_visible as "churchVisible",
          t.kind,
          -- how long the church has been waiting on us: since it was opened, or since their last message after our last answer
          case when t.status in ('RESOLVED', 'CLOSED') then null
               when t.first_response_at is null then t.created_at
               else (select max(u.created_at) from church_support_updates u where u.ticket_id = t.id and u.author = 'Church administrator'
                       and u.created_at > coalesce((select max(u2.created_at) from church_support_updates u2 where u2.ticket_id = t.id and u2.author <> 'Church administrator'), t.first_response_at)) end as "waitingSince"
        from support_tickets t
        left join churches c on c.id = t.church_id
        where ${where.join(" and ")}
        order by
          case t.status when 'OPEN' then 0 when 'PENDING' then 1 when 'RESOLVED' then 2 else 3 end,
          t.updated_at desc
        limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );
    const countRow = await db.one(
      `
        select count(*)::int as count
        from support_tickets t
        left join churches c on c.id = t.church_id
        where ${where.join(" and ")}
      `,
      params
    );
    return res.json({
      tickets: rows.map(serializeSupportTicket),
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    console.error("[super/tickets] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/tickets", requireSuperAdmin, async (req, res) => {
  try {
    const subject = normalize(req.body?.subject);
    const body = normalize(req.body?.body);
    const churchId = normalize(req.body?.churchId);
    const priority = normalizeSupportTicketPriority(req.body?.priority);
    const status = normalizeSupportTicketStatus(req.body?.status);
    const assigneeRaw = req.body?.assigneeEmail === null ? "" : normalize(req.body?.assigneeEmail);
    const assigneeEmail = assigneeRaw ? normalizeEmail(assigneeRaw) : null;
    if (!subject) return res.status(400).json({ error: "Ticket subject is required.", code: "ticket_subject_required" });
    if (churchId && !isUuid(churchId)) return res.status(400).json({ error: "Invalid church id.", code: "invalid_church_id" });
    if (assigneeRaw && !assigneeEmail) return res.status(400).json({ error: "Invalid assignee email.", code: "invalid_assignee_email" });

    const row = await db.one(
      `
        insert into support_tickets (
          church_id,
          subject,
          body,
          status,
          priority,
          assignee_email,
          created_by,
          source
        )
        values ($1::uuid,$2,$3,$4,$5,$6,$7,$8)
        returning
          id,
          church_id as "churchId",
          null as "churchName",
          subject,
          body,
          status,
          priority,
          assignee_email as "assigneeEmail",
          created_by as "createdBy",
          source,
          created_at as "createdAt",
          updated_at as "updatedAt"
      `,
      [churchId || null, subject, body, status, priority, assigneeEmail, superAdminEmail(req), normalize(req.body?.source) || "support_beta"]
    );
    await recordSuperAudit(req, {
      action: "support_ticket.create",
      targetType: "support_ticket",
      targetId: row.id,
      churchId: row.churchId,
      metadata: { subject, status, priority, assigneeEmail },
    });
    return res.status(201).json({ ok: true, ticket: serializeSupportTicket(row) });
  } catch (err) {
    console.error("[super/tickets] create error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/tickets/:id", requireSuperAdmin, async (req, res) => {
  try {
    const ticketId = normalize(req.params.id);
    if (!isUuid(ticketId)) return res.status(400).json({ error: "Invalid ticket id.", code: "invalid_ticket_id" });

    const sets = [];
    const params = [];
    let idx = 1;
    const patchMeta = {};
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "subject")) {
      const subject = normalize(req.body?.subject);
      if (!subject) return res.status(400).json({ error: "Ticket subject is required.", code: "ticket_subject_required" });
      sets.push(`subject = $${idx}`);
      params.push(subject);
      patchMeta.subject = subject;
      idx++;
    }
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "body")) {
      const body = normalize(req.body?.body);
      sets.push(`body = $${idx}`);
      params.push(body);
      patchMeta.bodyUpdated = true;
      idx++;
    }
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "status")) {
      const status = normalizeSupportTicketStatus(req.body?.status, "");
      if (!status) return res.status(400).json({ error: "Invalid ticket status.", code: "invalid_ticket_status" });
      sets.push(`status = $${idx}`);
      params.push(status);
      patchMeta.status = status;
      idx++;
      // taking a ticket out of Open is the first answer, when nothing was written to the church (support has a clock)
      if (status !== "OPEN") sets.push("first_response_at = coalesce(first_response_at, now())");
    }
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "priority")) {
      const priority = normalizeSupportTicketPriority(req.body?.priority, "");
      if (!priority) return res.status(400).json({ error: "Invalid ticket priority.", code: "invalid_ticket_priority" });
      sets.push(`priority = $${idx}`);
      params.push(priority);
      patchMeta.priority = priority;
      idx++;
    }
    if (Object.prototype.hasOwnProperty.call(req.body || {}, "assigneeEmail")) {
      const assigneeRaw = req.body?.assigneeEmail === null ? "" : normalize(req.body?.assigneeEmail);
      const assigneeEmail = assigneeRaw ? normalizeEmail(assigneeRaw) : null;
      if (assigneeRaw && !assigneeEmail) return res.status(400).json({ error: "Invalid assignee email.", code: "invalid_assignee_email" });
      sets.push(`assignee_email = $${idx}`);
      params.push(assigneeEmail);
      patchMeta.assigneeEmail = assigneeEmail;
      idx++;
    }
    if (!sets.length) return res.status(400).json({ error: "No ticket changes supplied.", code: "empty_ticket_patch" });
    sets.push("updated_at = now()");
    params.push(ticketId);

    const row = await db.oneOrNone(
      `
        update support_tickets
        set ${sets.join(", ")}
        where id = $${idx}::uuid
        returning
          id,
          church_id as "churchId",
          null as "churchName",
          subject,
          body,
          status,
          priority,
          assignee_email as "assigneeEmail",
          created_by as "createdBy",
          source,
          created_at as "createdAt",
          updated_at as "updatedAt"
      `,
      params
    );
    if (!row) return res.status(404).json({ error: "Ticket not found.", code: "ticket_not_found" });
    await recordSuperAudit(req, {
      action: "support_ticket.update",
      targetType: "support_ticket",
      targetId: row.id,
      churchId: row.churchId,
      metadata: patchMeta,
    });
    return res.json({ ok: true, ticket: serializeSupportTicket(row) });
  } catch (err) {
    console.error("[super/tickets] update error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/notes", requireSuperAdmin, async (req, res) => {
  try {
    const targetType = normalize(req.query.targetType).toLowerCase();
    const targetId = normalize(req.query.targetId);
    const churchId = normalize(req.query.churchId);
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    if (churchId && !isUuid(churchId)) return res.status(400).json({ error: "Invalid church id.", code: "invalid_church_id" });
    if ((!targetType || !targetId) && !churchId) {
      return res.status(400).json({ error: "Provide targetType and targetId, or churchId.", code: "note_target_required" });
    }

    const where = [];
    const params = [];
    let idx = 1;
    if (targetType && targetId) {
      where.push(`n.target_type = $${idx}`);
      params.push(targetType);
      idx++;
      where.push(`n.target_id = $${idx}`);
      params.push(targetId);
      idx++;
    }
    if (churchId) {
      where.push(`n.church_id = $${idx}::uuid`);
      params.push(churchId);
      idx++;
    }

    const rows = await db.manyOrNone(
      `
        select
          n.id,
          n.target_type as "targetType",
          n.target_id as "targetId",
          n.church_id as "churchId",
          c.name as "churchName",
          n.author_email as "authorEmail",
          n.body,
          n.created_at as "createdAt"
        from support_notes n
        left join churches c on c.id = n.church_id
        where ${where.join(" and ")}
        order by n.created_at desc
        limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );
    return res.json({ notes: rows.map(serializeSupportNote), meta: { limit, offset, returned: rows.length } });
  } catch (err) {
    console.error("[super/notes] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/notes", requireSuperAdmin, async (req, res) => {
  try {
    const targetType = normalize(req.body?.targetType).toLowerCase();
    const targetId = normalize(req.body?.targetId);
    const churchId = normalize(req.body?.churchId);
    const body = normalize(req.body?.body);
    if (!targetType || !targetId) return res.status(400).json({ error: "Note target is required.", code: "note_target_required" });
    if (!body) return res.status(400).json({ error: "Note body is required.", code: "note_body_required" });
    if (churchId && !isUuid(churchId)) return res.status(400).json({ error: "Invalid church id.", code: "invalid_church_id" });

    const row = await db.one(
      `
        insert into support_notes (
          target_type,
          target_id,
          church_id,
          author_email,
          body
        )
        values ($1,$2,$3::uuid,$4,$5)
        returning
          id,
          target_type as "targetType",
          target_id as "targetId",
          church_id as "churchId",
          null as "churchName",
          author_email as "authorEmail",
          body,
          created_at as "createdAt"
      `,
      [targetType, targetId, churchId || null, superAdminEmail(req), body]
    );
    await recordSuperAudit(req, {
      action: "support_note.create",
      targetType,
      targetId,
      churchId: row.churchId,
      metadata: { noteId: row.id },
    });
    return res.status(201).json({ ok: true, note: serializeSupportNote(row) });
  } catch (err) {
    console.error("[super/notes] create error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/search/donors", requireSuperAdmin, async (req, res) => {
  try {
    const search = normalize(req.query.q || req.query.search);
    if (search.length < 2) {
      return res.status(400).json({ error: "Search term must be at least 2 characters.", code: "search_too_short" });
    }
    const limit = Math.min(Math.max(Number(req.query.limit || 25), 1), 100);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const term = `%${search}%`;
    const rows = await db.manyOrNone(
      `
        select
          m.id,
          m.church_id as "churchId",
          c.name as "churchName",
          m.full_name as "fullName",
          m.phone,
          m.email,
          m.role,
          max(t.created_at) as "lastGiftAt",
          count(t.id)::int as "transactionCount",
          coalesce(sum(case when ${TX_STATUS_EXPR} in ('PAID','CONFIRMED','COMPLETED','RECORDED') then coalesce(t.amount, 0) else 0 end), 0)::numeric(12,2) as "lifetimeGiving"
        from members m
        join churches c on c.id = m.church_id
        left join payment_intents pi on pi.church_id = m.church_id
          and (
            pi.on_behalf_of_member_id = m.id
            or (m.email is not null and lower(coalesce(pi.payer_email, '')) = lower(m.email))
            or (m.phone is not null and coalesce(pi.payer_phone, pi.member_phone, '') = m.phone)
          )
        left join transactions t on t.payment_intent_id = pi.id
        left join funds f on f.id = t.fund_id
        where m.full_name ilike $1
           or coalesce(m.email, '') ilike $1
           or coalesce(m.phone, '') ilike $1
           or c.name ilike $1
        group by m.id, m.church_id, c.name, m.full_name, m.phone, m.email, m.role
        order by "lifetimeGiving" desc, m.full_name asc
        limit $2 offset $3
      `,
      [term, limit, offset]
    );
    return res.json({
      donors: rows.map((row) => ({
        id: row.id,
        churchId: row.churchId,
        churchName: row.churchName,
        fullName: row.fullName,
        phone: row.phone || null,
        email: row.email || null,
        role: row.role || null,
        lastGiftAt: row.lastGiftAt || null,
        transactionCount: Number(row.transactionCount || 0),
        lifetimeGiving: Number(row.lifetimeGiving || 0),
      })),
      meta: { limit, offset, returned: rows.length },
    });
  } catch (err) {
    console.error("[super/search/donors] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/search/transactions", requireSuperAdmin, async (req, res) => {
  try {
    const search = normalize(req.query.q || req.query.search);
    if (search.length < 2) {
      return res.status(400).json({ error: "Search term must be at least 2 characters.", code: "search_too_short" });
    }
    const limit = Math.min(Math.max(Number(req.query.limit || 25), 1), 100);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const { where, params: filterParams, nextParamIndex } = buildTransactionFilter({
      churchId: null,
      fundId: null,
      provider: null,
      status: null,
      source: null,
      search,
      from: null,
      to: null,
    });
    const rows = await db.manyOrNone(
      `
        select
          t.id,
          t.reference,
          t.amount,
          coalesce(t.amount_gross, t.amount)::numeric(12,2) as "amountGross",
          t.channel,
          t.provider,
          t.provider_payment_id as "providerPaymentId",
          ${TX_STATUS_EXPR} as status,
          ${TX_REFUND_JSON_SQL} as refund,
          ${TX_REFUND_JSON_SQL}->>'status' as "refundStatus",
          pi.m_payment_id as "paymentReference",
          pi.provider_intent_ref as "providerIntentRef",
          t.created_at as "createdAt",
          c.id as "churchId",
          c.name as "churchName",
          f.id as "fundId",
          ${TX_FUND_NAME_DISPLAY_SQL} as "fundName",
          coalesce(pi.payer_name, pi.member_name) as "memberName",
          case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_phone, pi.member_phone) end as "memberPhone",
          case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_email, null) end as "memberEmail"
        from transactions t
        join churches c on c.id = t.church_id
        join funds f on f.id = t.fund_id
        left join payment_intents pi on pi.id = t.payment_intent_id
        where ${where.join(" and ")}
        order by t.created_at desc
        limit $${nextParamIndex} offset $${nextParamIndex + 1}
      `,
      [...filterParams, limit, offset]
    );
    return res.json({ transactions: rows, meta: { limit, offset, returned: rows.length } });
  } catch (err) {
    console.error("[super/search/transactions] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/transactions/export", requireSuperOwner, async (req, res) => {
  try {
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : null;
    const fundId = typeof req.query.fundId === "string" && req.query.fundId.trim() ? req.query.fundId.trim() : null;
    const provider = typeof req.query.provider === "string" && req.query.provider.trim() ? req.query.provider.trim() : null;
    const statusParam = typeof req.query.status === "string" && req.query.status.trim() ? req.query.status.trim() : "PAID";
    const status = String(statusParam).toUpperCase() === "ALL" ? null : statusParam;
    const source = typeof req.query.source === "string" && req.query.source.trim() ? req.query.source.trim() : null;
    const search = typeof req.query.search === "string" ? req.query.search.trim() : "";
    const from = parseDate(req.query.from, false);
    const to = parseDate(req.query.to, true);
    const limit = Math.min(Math.max(Number(req.query.limit || 5000), 1), 10000);

    const { where, params, nextParamIndex } = buildTransactionFilter({
      churchId,
      fundId,
      provider,
      status,
      source,
      search,
      from,
      to,
    });

    const rows = await db.manyOrNone(
      `
      select
        t.id,
        t.reference,
        t.amount,
        coalesce(t.platform_fee_amount,0)::numeric(12,2) as "platformFeeAmount",
        coalesce(t.payfast_fee_amount,0)::numeric(12,2) as "payfastFeeAmount",
        coalesce(t.church_net_amount, t.amount)::numeric(12,2) as "churchNetAmount",
        coalesce(t.amount_gross, t.amount)::numeric(12,2) as "amountGross",
        coalesce(t.superadmin_cut_amount,0)::numeric(12,2) as "superadminCutAmount",
        t.channel,
        t.provider,
        ${TX_STATUS_EXPR} as status,
        ${TX_REFUND_JSON_SQL}->>'status' as "refundStatus",
        case when coalesce(${TX_REFUND_JSON_SQL}->>'amount', '') ~ '^[0-9]+(\\.[0-9]+)?$'
          then (${TX_REFUND_JSON_SQL}->>'amount')::numeric(12,2)
          else null
        end as "refundAmount",
        pi.service_date as "serviceDate",
        t.created_at as "createdAt",
        c.name as "churchName",
        ${TX_FUND_CODE_DISPLAY_SQL} as "fundCode",
        ${TX_FUND_NAME_DISPLAY_SQL} as "fundName",
        coalesce(pi.payer_name, pi.member_name) as "memberName",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_phone, pi.member_phone) end as "memberPhone",
        case when lower(coalesce(pi.payer_type, t.payer_type, '')) in ('anonymous', 'unattributed') then null else coalesce(pi.payer_email, null) end as "memberEmail",
        coalesce(pi.payer_type, 'member') as "payerType",
        ${PI_SOURCE_TEXT_SQL} as "paymentSource",
        pi.on_behalf_of_member_id as "onBehalfOfMemberId",
        ob.full_name as "onBehalfOfMemberName",
        ob.phone as "onBehalfOfMemberPhone",
        ob.email as "onBehalfOfMemberEmail"
      from transactions t
      join churches c on c.id = t.church_id
      join funds f on f.id = t.fund_id
      left join payment_intents pi on pi.id = t.payment_intent_id
      left join members ob on ob.id = pi.on_behalf_of_member_id
      where ${where.join(" and ")}
      order by t.created_at desc
      limit $${nextParamIndex}
      `,
      [...params, limit]
    );

    const header = [
      "id",
      "reference",
      "donationAmount",
      "feeAmount",
      "providerFeeAmount",
      "churchNetAmount",
      "totalCharged",
      "superadminCutAmount",
      "channel",
      "provider",
      "status",
      "createdAt",
      "churchName",
      "fundCode",
      "fundName",
      "memberName",
      "memberPhone",
      "memberEmail",
      "payerType",
      "paymentSource",
    ];
    const lines = [header.join(",")];
    for (const row of rows) {
      lines.push(
        [
          csvEscape(row.id),
          csvEscape(row.reference),
          csvEscape(row.amount),
          csvEscape(row.platformFeeAmount),
          csvEscape(row.payfastFeeAmount),
          csvEscape(row.churchNetAmount),
          csvEscape(row.amountGross),
          csvEscape(row.superadminCutAmount),
          csvEscape(row.channel),
          csvEscape(row.provider),
          csvEscape(row.status),
          csvEscape(row.createdAt),
          csvEscape(row.churchName),
          csvEscape(row.fundCode),
          csvEscape(row.fundName),
          csvEscape(row.memberName),
          csvEscape(row.memberPhone),
          csvEscape(row.memberEmail),
          csvEscape(row.payerType),
          csvEscape(row.paymentSource),
        ].join(",")
      );
    }

    const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-");
    res.setHeader("Content-Type", "text/csv; charset=utf-8");
    res.setHeader("Content-Disposition", `attachment; filename="super-transactions-${stamp}.csv"`);
    res.status(200).send(lines.join("\n"));
  } catch (err) {
    console.error("[super/transactions] export error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/funds", requireSuperOwner, async (req, res) => {
  try {
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : null;
    const search = typeof req.query.search === "string" ? req.query.search.trim() : "";
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 300);
    const offset = Math.max(Number(req.query.offset || 0), 0);

    const where = ["1=1"];
    const params = [];
    let idx = 1;

    if (churchId) {
      where.push(`f.church_id = $${idx}`);
      params.push(churchId);
      idx++;
    }
    if (search) {
      where.push(`(coalesce(f.name, '') ilike $${idx} or coalesce(f.code, '') ilike $${idx} or coalesce(c.name, '') ilike $${idx})`);
      params.push(`%${search}%`);
      idx++;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from funds f
      join churches c on c.id = f.church_id
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        f.id,
        f.church_id as "churchId",
        c.name as "churchName",
        f.code,
        f.name,
        coalesce(f.active, true) as active,
        f.created_at as "createdAt"
      from funds f
      join churches c on c.id = f.church_id
      where ${where.join(" and ")}
      order by f.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    res.json({
      funds: rows,
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    console.error("[super/funds] list error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

function normalizeFormOrganizerStatus(value, fallback = "REQUESTED") {
  const status = normalize(value).toUpperCase().replace(/[^A-Z_]/g, "_");
  if (["REQUESTED", "APPROVED", "PAUSED", "REJECTED"].includes(status)) return status;
  return fallback;
}

function normalizeFormOrganizerRiskLevel(value, fallback = "MEDIUM") {
  const risk = normalize(value).toUpperCase().replace(/[^A-Z_]/g, "_");
  if (["LOW", "MEDIUM", "HIGH", "CRITICAL"].includes(risk)) return risk;
  return fallback;
}

function normalizeFormOrganizerPayoutStatus(value, fallback = "REVIEW_REQUIRED") {
  const status = normalize(value).toUpperCase().replace(/[^A-Z_]/g, "_");
  if (["REVIEW_REQUIRED", "READY", "PAUSED", "REJECTED"].includes(status)) return status;
  return fallback;
}

function payoutStatusForFormOrganizerStatus(status, fallback = "REVIEW_REQUIRED") {
  const nextStatus = normalizeFormOrganizerStatus(status, "");
  if (nextStatus === "APPROVED") return "READY";
  if (nextStatus === "PAUSED") return "PAUSED";
  if (nextStatus === "REJECTED") return "REJECTED";
  if (nextStatus === "REQUESTED") return "REVIEW_REQUIRED";
  return normalizeFormOrganizerPayoutStatus(fallback, "REVIEW_REQUIRED");
}

function normalizeFormOrganizerControls(value, fallback = []) {
  const raw = Array.isArray(value)
    ? value
    : normalize(value)
        .split(/[\n,]+/)
        .map((item) => item.trim())
        .filter(Boolean);
  const source = raw.length ? raw : Array.isArray(fallback) ? fallback : [];
  const seen = new Set();
  const controls = [];
  source.forEach((item) => {
    const text = normalize(item).slice(0, 180);
    if (!text) return;
    const key = text.toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    controls.push(text);
  });
  return controls.slice(0, 12);
}

function formOrganizerBadgeClass(status) {
  const value = normalize(status).toUpperCase();
  if (value === "APPROVED" || value === "READY" || value === "LOW") return "active";
  if (value === "REQUESTED" || value === "REVIEW_REQUIRED" || value === "MEDIUM") return "pending";
  if (value === "PAUSED" || value === "HIGH") return "inactive";
  return "failed";
}

function mapSuperFormOrganizer(row) {
  const metadata = row?.metadata && typeof row.metadata === "object" && !Array.isArray(row.metadata) ? row.metadata : {};
  return {
    id: row?.id || "",
    slug: row?.slug || "",
    name: row?.name || "",
    organizationType: row?.organizationType || "MINISTRY",
    status: normalizeFormOrganizerStatus(row?.status, "REQUESTED"),
    statusClass: formOrganizerBadgeClass(row?.status),
    payoutStatus: normalizeFormOrganizerPayoutStatus(row?.payoutStatus, "REVIEW_REQUIRED"),
    payoutStatusClass: formOrganizerBadgeClass(row?.payoutStatus),
    riskLevel: normalizeFormOrganizerRiskLevel(row?.riskLevel, "MEDIUM"),
    riskClass: formOrganizerBadgeClass(row?.riskLevel),
    contactName: row?.contactName || "",
    contactEmail: row?.contactEmail || "",
    contactPhone: row?.contactPhone || "",
    country: row?.country || "South Africa",
    city: row?.city || "",
    bankName: row?.bankName || "",
    bankAccountName: row?.bankAccountName || "",
    bankAccountLast4: row?.bankAccountLast4 || "",
    verificationNotes: row?.verificationNotes || "",
    requiredControls: Array.isArray(row?.requiredControls) ? row.requiredControls : [],
    metadata,
    formCount: Number(row?.formCount || 0),
    submissionCount: Number(row?.submissionCount || 0),
    paymentReviewCount: Number(row?.paymentReviewCount || 0),
    lastFormTitle: row?.lastFormTitle || "",
    lastFormSlug: row?.lastFormSlug || "",
    lastFormUpdatedAt: row?.lastFormUpdatedAt || null,
    publicUrl: row?.slug ? `${normalizeApiBaseUrl()}/forms/o/${encodeURIComponent(row.slug)}` : "",
    approvedAt: row?.approvedAt || null,
    reviewedBy: row?.reviewedBy || "",
    reviewedAt: row?.reviewedAt || null,
    createdAt: row?.createdAt || null,
    updatedAt: row?.updatedAt || null,
  };
}

router.get("/form-organizers", requireSuperAdmin, async (req, res) => {
  try {
    const hasOrganizers = await hasTable("churpay_form_organizers").catch(() => false);
    if (!hasOrganizers) return res.json({ organizers: [], meta: { count: 0, returned: 0 } });

    const status = normalizeFormOrganizerStatus(req.query.status, "");
    const search = normalize(req.query.search);
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 300);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const where = ["1=1"];
    const params = [];
    let idx = 1;

    if (status) {
      where.push(`upper(coalesce(o.status, 'REQUESTED')) = $${idx++}`);
      params.push(status);
    }
    if (search) {
      where.push(`(
        o.name ilike $${idx}
        or o.slug ilike $${idx}
        or o.contact_name ilike $${idx}
        or o.contact_email ilike $${idx}
        or o.contact_phone ilike $${idx}
      )`);
      params.push(`%${search}%`);
      idx += 1;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from churpay_form_organizers o
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      with form_counts as (
        select organizer_id, count(*)::int as form_count, max(updated_at) as last_form_updated_at
        from churpay_forms
        where owner_type = 'ORGANIZER'
        group by organizer_id
      ),
      submission_counts as (
        select
          f.organizer_id,
          count(s.id)::int as submission_count,
          count(s.id) filter (
            where s.status = 'PAYMENT_REVIEW'
               or s.payment_status in ('PENDING', 'PROOF_UPLOADED')
          )::int as payment_review_count
        from churpay_forms f
        left join churpay_form_submissions s on s.form_id = f.id
        where f.owner_type = 'ORGANIZER'
        group by f.organizer_id
      ),
      latest_forms as (
        select distinct on (organizer_id)
          organizer_id,
          title as last_form_title,
          slug as last_form_slug,
          updated_at as last_form_updated_at
        from churpay_forms
        where owner_type = 'ORGANIZER'
        order by organizer_id, updated_at desc nulls last, created_at desc
      )
      select
        o.id,
        o.slug,
        o.name,
        o.organization_type as "organizationType",
        o.contact_name as "contactName",
        o.contact_email as "contactEmail",
        o.contact_phone as "contactPhone",
        o.country,
        o.city,
        upper(coalesce(o.status, 'REQUESTED')) as status,
        coalesce(o.bank_name, '') as "bankName",
        coalesce(o.bank_account_name, '') as "bankAccountName",
        coalesce(o.bank_account_last4, '') as "bankAccountLast4",
        coalesce(o.verification_notes, '') as "verificationNotes",
        coalesce(o.risk_level, 'MEDIUM') as "riskLevel",
        coalesce(o.payout_status, 'REVIEW_REQUIRED') as "payoutStatus",
        coalesce(o.review_required_controls, '[]'::jsonb) as "requiredControls",
        coalesce(o.metadata, '{}'::jsonb) as metadata,
        coalesce(fc.form_count, 0)::int as "formCount",
        coalesce(sc.submission_count, 0)::int as "submissionCount",
        coalesce(sc.payment_review_count, 0)::int as "paymentReviewCount",
        lf.last_form_title as "lastFormTitle",
        lf.last_form_slug as "lastFormSlug",
        coalesce(lf.last_form_updated_at, fc.last_form_updated_at) as "lastFormUpdatedAt",
        o.approved_at as "approvedAt",
        o.reviewed_by as "reviewedBy",
        o.reviewed_at as "reviewedAt",
        o.created_at as "createdAt",
        o.updated_at as "updatedAt"
      from churpay_form_organizers o
      left join form_counts fc on fc.organizer_id = o.id
      left join submission_counts sc on sc.organizer_id = o.id
      left join latest_forms lf on lf.organizer_id = o.id
      where ${where.join(" and ")}
      order by
        case upper(coalesce(o.status, 'REQUESTED'))
          when 'REQUESTED' then 0
          when 'PAUSED' then 1
          when 'APPROVED' then 2
          else 3
        end,
        case coalesce(o.risk_level, 'MEDIUM')
          when 'CRITICAL' then 0
          when 'HIGH' then 1
          when 'MEDIUM' then 2
          else 3
        end,
        coalesce(o.reviewed_at, o.updated_at, o.created_at) desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    return res.json({
      organizers: rows.map(mapSuperFormOrganizer),
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Forms organizer review is not ready yet. Run migrations and retry." });
    }
    console.error("[super/form-organizers] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/form-organizers/:organizerId", requireSuperAdmin, async (req, res) => {
  try {
    const organizerId = normalize(req.params.organizerId);
    if (!isUuid(organizerId)) return res.status(400).json({ error: "Organizer ID must be a valid UUID" });

    const organizerRow = await db.oneOrNone(
      `
      with form_counts as (
        select organizer_id, count(*)::int as form_count, max(updated_at) as last_form_updated_at
        from churpay_forms
        where owner_type = 'ORGANIZER'
        group by organizer_id
      ),
      submission_counts as (
        select
          f.organizer_id,
          count(s.id)::int as submission_count,
          count(s.id) filter (
            where s.status = 'PAYMENT_REVIEW'
               or s.payment_status in ('PENDING', 'PROOF_UPLOADED')
          )::int as payment_review_count
        from churpay_forms f
        left join churpay_form_submissions s on s.form_id = f.id
        where f.owner_type = 'ORGANIZER'
        group by f.organizer_id
      ),
      latest_forms as (
        select distinct on (organizer_id)
          organizer_id,
          title as last_form_title,
          slug as last_form_slug,
          updated_at as last_form_updated_at
        from churpay_forms
        where owner_type = 'ORGANIZER'
        order by organizer_id, updated_at desc nulls last, created_at desc
      )
      select
        o.id,
        o.slug,
        o.name,
        o.organization_type as "organizationType",
        o.contact_name as "contactName",
        o.contact_email as "contactEmail",
        o.contact_phone as "contactPhone",
        o.country,
        o.city,
        upper(coalesce(o.status, 'REQUESTED')) as status,
        coalesce(o.bank_name, '') as "bankName",
        coalesce(o.bank_account_name, '') as "bankAccountName",
        coalesce(o.bank_account_last4, '') as "bankAccountLast4",
        coalesce(o.verification_notes, '') as "verificationNotes",
        coalesce(o.risk_level, 'MEDIUM') as "riskLevel",
        coalesce(o.payout_status, 'REVIEW_REQUIRED') as "payoutStatus",
        coalesce(o.review_required_controls, '[]'::jsonb) as "requiredControls",
        coalesce(o.metadata, '{}'::jsonb) as metadata,
        coalesce(fc.form_count, 0)::int as "formCount",
        coalesce(sc.submission_count, 0)::int as "submissionCount",
        coalesce(sc.payment_review_count, 0)::int as "paymentReviewCount",
        lf.last_form_title as "lastFormTitle",
        lf.last_form_slug as "lastFormSlug",
        coalesce(lf.last_form_updated_at, fc.last_form_updated_at) as "lastFormUpdatedAt",
        o.approved_at as "approvedAt",
        o.reviewed_by as "reviewedBy",
        o.reviewed_at as "reviewedAt",
        o.created_at as "createdAt",
        o.updated_at as "updatedAt"
      from churpay_form_organizers o
      left join form_counts fc on fc.organizer_id = o.id
      left join submission_counts sc on sc.organizer_id = o.id
      left join latest_forms lf on lf.organizer_id = o.id
      where o.id = $1
      limit 1
      `,
      [organizerId]
    );
    if (!organizerRow) return res.status(404).json({ error: "Organizer not found" });

    const forms = await db.manyOrNone(
      `
      select
        f.id,
        f.slug,
        f.title,
        f.description,
        f.form_type as "formType",
        f.status,
        f.visibility,
        f.currency,
        coalesce(f.amount, 0)::numeric as amount,
        coalesce(f.deposit_percent, 0)::numeric as "depositPercent",
        f.payment_mode as "paymentMode",
        f.require_payment_proof as "requirePaymentProof",
        coalesce(f.settings, '{}'::jsonb) as settings,
        count(s.id)::int as "submissionCount",
        count(s.id) filter (
          where s.status = 'PAYMENT_REVIEW'
             or s.payment_status in ('PENDING', 'PROOF_UPLOADED')
        )::int as "paymentReviewCount",
        f.created_at as "createdAt",
        f.updated_at as "updatedAt"
      from churpay_forms f
      left join churpay_form_submissions s on s.form_id = f.id
      where f.organizer_id = $1
        and f.owner_type = 'ORGANIZER'
      group by f.id
      order by f.updated_at desc nulls last, f.created_at desc
      limit 50
      `,
      [organizerId]
    );

    const submissions = await db.manyOrNone(
      `
      select
        s.id,
        s.form_id as "formId",
        f.title as "formTitle",
        s.full_name as "fullName",
        s.email,
        s.phone,
        s.status,
        s.currency,
        coalesce(s.amount, 0)::numeric as amount,
        s.payment_status as "paymentStatus",
        s.payment_method as "paymentMethod",
        s.proof_file_name as "proofFileName",
        s.review_note as "reviewNote",
        s.receipt_reference as "receiptReference",
        s.created_at as "createdAt",
        s.reviewed_at as "reviewedAt",
        s.confirmed_at as "confirmedAt"
      from churpay_form_submissions s
      join churpay_forms f on f.id = s.form_id
      where f.organizer_id = $1
        and f.owner_type = 'ORGANIZER'
      order by s.created_at desc
      limit 50
      `,
      [organizerId]
    );

    const hasAudit = await hasTable("churpay_form_organizer_audit_logs").catch(() => false);
    const auditLogs = hasAudit
      ? await db.manyOrNone(
          `
          select
            id,
            action,
            from_status as "fromStatus",
            to_status as "toStatus",
            actor_email as "actorEmail",
            note,
            before_data as "beforeData",
            after_data as "afterData",
            created_at as "createdAt"
          from churpay_form_organizer_audit_logs
          where organizer_id = $1
          order by created_at desc
          limit 50
          `,
          [organizerId]
        )
      : [];

    return res.json({
      organizer: mapSuperFormOrganizer(organizerRow),
      forms: forms.map((row) => ({
        ...row,
        amount: Number(row.amount || 0),
        depositPercent: Number(row.depositPercent || 0),
        submissionCount: Number(row.submissionCount || 0),
        paymentReviewCount: Number(row.paymentReviewCount || 0),
      })),
      submissions: submissions.map((row) => ({
        ...row,
        amount: Number(row.amount || 0),
      })),
      auditLogs,
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Forms organizer review is not ready yet. Run migrations and retry." });
    }
    console.error("[super/form-organizers] detail error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/form-organizers/:organizerId", requireSuperOwner, async (req, res) => {
  try {
    const organizerId = normalize(req.params.organizerId);
    if (!isUuid(organizerId)) return res.status(400).json({ error: "Organizer ID must be a valid UUID" });

    const existing = await db.oneOrNone(
      `
      select
        id,
        slug,
        name,
        organization_type as "organizationType",
        contact_name as "contactName",
        contact_email as "contactEmail",
        contact_phone as "contactPhone",
        country,
        city,
        upper(coalesce(status, 'REQUESTED')) as status,
        coalesce(bank_name, '') as "bankName",
        coalesce(bank_account_name, '') as "bankAccountName",
        coalesce(bank_account_last4, '') as "bankAccountLast4",
        coalesce(verification_notes, '') as "verificationNotes",
        coalesce(risk_level, 'MEDIUM') as "riskLevel",
        coalesce(payout_status, 'REVIEW_REQUIRED') as "payoutStatus",
        coalesce(review_required_controls, '[]'::jsonb) as "requiredControls",
        coalesce(metadata, '{}'::jsonb) as metadata
      from churpay_form_organizers
      where id = $1
      limit 1
      `,
      [organizerId]
    );
    if (!existing) return res.status(404).json({ error: "Organizer not found" });

    const body = req.body || {};
    const hasStatus = Object.prototype.hasOwnProperty.call(body, "status");
    const hasRisk = Object.prototype.hasOwnProperty.call(body, "riskLevel");
    const hasPayout = Object.prototype.hasOwnProperty.call(body, "payoutStatus");
    const hasControls = Object.prototype.hasOwnProperty.call(body, "requiredControls");
    const nextStatus = hasStatus
      ? normalizeFormOrganizerStatus(body.status, existing.status)
      : normalizeFormOrganizerStatus(existing.status, "REQUESTED");
    const nextRiskLevel = hasRisk
      ? normalizeFormOrganizerRiskLevel(body.riskLevel, existing.riskLevel)
      : normalizeFormOrganizerRiskLevel(existing.riskLevel, "MEDIUM");
    const nextPayoutStatus = hasPayout
      ? normalizeFormOrganizerPayoutStatus(body.payoutStatus, existing.payoutStatus)
      : hasStatus
        ? payoutStatusForFormOrganizerStatus(nextStatus, existing.payoutStatus)
        : normalizeFormOrganizerPayoutStatus(existing.payoutStatus, "REVIEW_REQUIRED");
    const verificationNotes = Object.prototype.hasOwnProperty.call(body, "verificationNotes")
      ? normalize(body.verificationNotes).slice(0, 2000)
      : existing.verificationNotes || "";
    const bankName = Object.prototype.hasOwnProperty.call(body, "bankName")
      ? normalize(body.bankName).slice(0, 120)
      : existing.bankName || "";
    const bankAccountName = Object.prototype.hasOwnProperty.call(body, "bankAccountName")
      ? normalize(body.bankAccountName).slice(0, 160)
      : existing.bankAccountName || "";
    const bankAccountLast4 = Object.prototype.hasOwnProperty.call(body, "bankAccountLast4")
      ? normalize(body.bankAccountLast4).replace(/\D+/g, "").slice(-4)
      : existing.bankAccountLast4 || "";
    const requiredControls = hasControls
      ? normalizeFormOrganizerControls(body.requiredControls, existing.requiredControls)
      : normalizeFormOrganizerControls(existing.requiredControls || []);
    const reviewNote = normalize(body.note || body.reviewNote || verificationNotes).slice(0, 1000);
    const action = normalize(body.action || `organizer_${nextStatus.toLowerCase()}`).slice(0, 80);

    if (nextStatus === "APPROVED" && !verificationNotes) {
      return res.status(400).json({ error: "Add verification notes before approving this organizer." });
    }

    const updated = await db.tx(async (t) => {
      const row = await t.one(
        `
        update churpay_form_organizers
        set
          status = $2,
          risk_level = $3,
          payout_status = $4,
          bank_name = nullif($5, ''),
          bank_account_name = nullif($6, ''),
          bank_account_last4 = nullif($7, ''),
          verification_notes = nullif($8, ''),
          review_required_controls = $9::jsonb,
          reviewed_by = $10,
          reviewed_at = now(),
          approved_at = case
            when $2 = 'APPROVED' then coalesce(approved_at, now())
            when $2 = 'REJECTED' then null
            else approved_at
          end,
          updated_at = now()
        where id = $1
        returning
          id,
          slug,
          name,
          organization_type as "organizationType",
          contact_name as "contactName",
          contact_email as "contactEmail",
          contact_phone as "contactPhone",
          country,
          city,
          upper(coalesce(status, 'REQUESTED')) as status,
          coalesce(bank_name, '') as "bankName",
          coalesce(bank_account_name, '') as "bankAccountName",
          coalesce(bank_account_last4, '') as "bankAccountLast4",
          coalesce(verification_notes, '') as "verificationNotes",
          coalesce(risk_level, 'MEDIUM') as "riskLevel",
          coalesce(payout_status, 'REVIEW_REQUIRED') as "payoutStatus",
          coalesce(review_required_controls, '[]'::jsonb) as "requiredControls",
          coalesce(metadata, '{}'::jsonb) as metadata,
          0::int as "formCount",
          0::int as "submissionCount",
          0::int as "paymentReviewCount",
          null::text as "lastFormTitle",
          null::text as "lastFormSlug",
          null::timestamptz as "lastFormUpdatedAt",
          approved_at as "approvedAt",
          reviewed_by as "reviewedBy",
          reviewed_at as "reviewedAt",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [
          organizerId,
          nextStatus,
          nextRiskLevel,
          nextPayoutStatus,
          bankName,
          bankAccountName,
          bankAccountLast4,
          verificationNotes,
          JSON.stringify(requiredControls),
          superAdminEmail(req),
        ]
      );

      await t.none(
        `
        insert into churpay_form_organizer_audit_logs (
          organizer_id,
          action,
          from_status,
          to_status,
          actor_email,
          note,
          before_data,
          after_data
        ) values (
          $1,$2,$3,$4,$5,nullif($6,''),$7::jsonb,$8::jsonb
        )
        `,
        [
          organizerId,
          action,
          existing.status,
          nextStatus,
          superAdminEmail(req),
          reviewNote,
          JSON.stringify(existing),
          JSON.stringify({
            status: nextStatus,
            riskLevel: nextRiskLevel,
            payoutStatus: nextPayoutStatus,
            bankName,
            bankAccountName,
            bankAccountLast4,
            verificationNotes,
            requiredControls,
          }),
        ]
      );
      return row;
    });

    await recordSuperAudit(req, {
      action: "form_organizer.review",
      targetType: "form_organizer",
      targetId: organizerId,
      metadata: {
        action,
        fromStatus: existing.status,
        toStatus: nextStatus,
        payoutStatus: nextPayoutStatus,
        riskLevel: nextRiskLevel,
        organizer: existing.name || existing.slug || organizerId,
      },
    });

    return res.json({
      organizer: mapSuperFormOrganizer(updated),
      message: "Organizer review updated.",
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Forms organizer review is not ready yet. Run migrations and retry." });
    }
    console.error("[super/form-organizers] update error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/projects", requireSuperAdmin, async (req, res) => {
  try {
    const hasProjects = await hasTable("church_projects").catch(() => false);
    if (!hasProjects) return res.json({ projects: [], meta: { count: 0, returned: 0 } });

    const status = normalize(req.query.status).toUpperCase();
    const churchId = normalize(req.query.churchId);
    const search = normalize(req.query.search);
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 300);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const where = ["1=1"];
    const params = [];
    let idx = 1;

    if (status) {
      where.push(`upper(coalesce(cp.status, 'DRAFT')) = $${idx++}`);
      params.push(status);
    }
    if (churchId) {
      where.push(`cp.church_id = $${idx++}`);
      params.push(churchId);
    }
    if (search) {
      where.push(`(cp.title ilike $${idx} or cp.summary ilike $${idx} or c.name ilike $${idx} or f.name ilike $${idx})`);
      params.push(`%${search}%`);
      idx++;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from church_projects cp
      join churches c on c.id = cp.church_id
      left join funds f on f.id = cp.fund_id
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      with project_giving as (
        select
          cp.id as project_id,
          coalesce(sum(coalesce(t.amount, 0))::numeric, 0) as raised_amount
        from church_projects cp
        left join transactions t
          on t.church_id = cp.church_id
         and cp.fund_id is not null
         and t.fund_id = cp.fund_id
        left join payment_intents pi on pi.id = t.payment_intent_id
        where 1=1
          and upper(coalesce(
            pi.status,
            case
              when t.provider in ('paystack', 'payfast', 'simulated', 'manual', 'cash') then 'PAID'
              when t.provider is null then 'PAID'
              else upper(t.provider)
            end
          )) in ('PAID', 'CONFIRMED', 'COMPLETED')
        group by cp.id
      )
      select
        cp.id,
        cp.church_id as "churchId",
        c.name as "churchName",
        c.join_code as "joinCode",
        cp.title,
        cp.summary,
        cp.story,
        cp.cover_image_url as "coverImageUrl",
        coalesce(cp.image_urls, '[]'::jsonb) as "imageUrls",
        cp.review_comment as "reviewComment",
        coalesce(cp.review_criteria, '{}'::jsonb) as "reviewCriteria",
        cp.reviewed_at as "reviewedAt",
        cp.starts_at as "startsAt",
        cp.ends_at as "endsAt",
        coalesce(cp.target_amount, 0)::numeric as "targetAmount",
        coalesce(pg.raised_amount, 0)::numeric as "raisedAmount",
        upper(coalesce(cp.status, 'DRAFT')) as status,
        upper(coalesce(cp.visibility, 'PUBLIC')) as visibility,
        cp.created_at as "createdAt",
        cp.approved_at as "approvedAt",
        f.id as "fundId",
        f.name as "fundName",
        f.code as "fundCode"
      from church_projects cp
      join churches c on c.id = cp.church_id
      left join funds f on f.id = cp.fund_id
      left join project_giving pg on pg.project_id = cp.id
      where ${where.join(" and ")}
      order by
        case upper(coalesce(cp.status, 'DRAFT')) when 'PENDING' then 0 when 'APPROVED' then 1 else 2 end,
        cp.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    res.json({
      projects: rows.map((row) => ({
        ...row,
        targetAmount: Number(row.targetAmount || 0),
        raisedAmount: Number(row.raisedAmount || 0),
      })),
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    console.error("[super/projects] list error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/projects/:id", requireSuperAdmin, async (req, res) => {
  try {
    const id = normalize(req.params.id);
    if (!id) return res.status(400).json({ error: "Project ID is required" });
    const action = normalize(req.body?.action).toUpperCase();
    if (!["APPROVE", "REJECT", "ARCHIVE"].includes(action)) {
      return res.status(400).json({ error: "Project action must be approve, reject, or archive" });
    }
    const reviewComment = normalize(req.body?.reviewComment).slice(0, 2000);
    const criteriaInput =
      req.body?.reviewCriteria && typeof req.body.reviewCriteria === "object" && !Array.isArray(req.body.reviewCriteria)
        ? req.body.reviewCriteria
        : {};
    const reviewCriteria = {
      pictures: !!criteriaInput.pictures,
      details: !!criteriaInput.details,
      target: !!criteriaInput.target,
      fund: !!criteriaInput.fund,
      publicFit: !!criteriaInput.publicFit,
    };
    if (action === "REJECT" && !reviewComment) {
      return res.status(400).json({ error: "Add a review comment so the church knows what to fix." });
    }
    const existing = await db.oneOrNone("select id, title from church_projects where id=$1", [id]);
    if (!existing) return res.status(404).json({ error: "Project not found" });

    const nextStatus = action === "APPROVE" ? "APPROVED" : action === "REJECT" ? "PENDING" : "ARCHIVED";
    const actor = req.superAdmin?.email || "super";
    const row = await db.one(
      `
      update church_projects
      set
        status = $2,
        approved_at = case when $2 = 'APPROVED' then now() else approved_at end,
        approved_by = case when $2 = 'APPROVED' and $3::uuid is not null then $3::uuid else approved_by end,
        review_comment = $4,
        review_criteria = $5::jsonb,
        reviewed_at = now(),
        reviewed_by = case when $3::uuid is not null then $3::uuid else reviewed_by end,
        updated_at = now()
      where id = $1
      returning id, title, status, review_comment as "reviewComment", review_criteria as "reviewCriteria", reviewed_at as "reviewedAt", updated_at as "updatedAt"
      `,
      [
        id,
        nextStatus,
        /^[0-9a-fA-F-]{36}$/.test(String(req.user?.id || "")) ? req.user.id : null,
        reviewComment || null,
        JSON.stringify(reviewCriteria),
      ]
    );
    console.info("[super/projects] status", { id, status: nextStatus, actor });
    await recordSuperAudit(req, {
      action: "church_project.review",
      targetType: "church_project",
      targetId: id,
      metadata: {
        action,
        status: nextStatus,
        title: existing.title || null,
        reviewComment: reviewComment || null,
      },
    });
    res.json({ project: row });
  } catch (err) {
    console.error("[super/projects] update error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/funds/:id", requireSuperOwner, async (req, res) => {
  try {
    const id = String(req.params.id || "").trim();
    if (!id) return res.status(400).json({ error: "Fund ID is required" });

    const existing = await db.oneOrNone(`select id, code from funds where id = $1`, [id]);
    if (!existing) return res.status(404).json({ error: "Fund not found" });
    const isRequiredFund = ["general", "tithe"].includes(String(existing.code || "").trim().toLowerCase());

    const sets = [];
    const params = [];
    let idx = 1;

    if (typeof req.body?.name !== "undefined") {
      const name = String(req.body.name || "").trim();
      if (!name) return res.status(400).json({ error: "Fund name is required" });
      sets.push(`name = $${idx++}`);
      params.push(name);
    }

    if (typeof req.body?.code !== "undefined") {
      const code = String(req.body.code || "").trim().toLowerCase();
      if (!code) return res.status(400).json({ error: "Fund code is required" });
      if (isRequiredFund && code !== String(existing.code || "").trim().toLowerCase()) {
        return res.status(400).json({ error: "General Offering and Tithe fund codes cannot be changed" });
      }
      sets.push(`code = $${idx++}`);
      params.push(code);
    }

    if (typeof req.body?.active !== "undefined") {
      const requestedActive = !["false", "0", "no", "off"].includes(String(req.body.active).trim().toLowerCase());
      if (isRequiredFund && requestedActive === false) {
        return res.status(400).json({ error: "General Offering and Tithe are required funds and cannot be disabled" });
      }
      sets.push(`active = $${idx++}`);
      params.push(requestedActive);
    }

    if (!sets.length) return res.status(400).json({ error: "No updates supplied" });
    params.push(id);

    const row = await db.oneOrNone(
      `
      update funds
      set ${sets.join(", ")}
      where id = $${idx}
      returning id, church_id as "churchId", code, name, coalesce(active, true) as active, created_at as "createdAt"
      `,
      params
    );
    res.json({ fund: row });
  } catch (err) {
    if (err?.code === "23505") return res.status(409).json({ error: "Fund code already exists for this church" });
    console.error("[super/funds] patch error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/qr", requireSuperOwner, async (req, res) => {
  try {
    const churchId = String(req.query.churchId || "").trim();
    const fundId = String(req.query.fundId || "").trim();
    const amountRaw = req.query.amount;
    if (!churchId || !fundId) return res.status(400).json({ error: "churchId and fundId are required" });

    const church = await db.oneOrNone(`select id, name, join_code as "joinCode" from churches where id = $1`, [churchId]);
    if (!church) return res.status(404).json({ error: "Church not found" });
    if (!church.joinCode) return res.status(400).json({ error: "Church join code is missing" });
    const fund = await db.oneOrNone(`select id, code, name, coalesce(active, true) as active from funds where id = $1 and church_id = $2`, [fundId, churchId]);
    if (!fund) return res.status(404).json({ error: "Fund not found" });

    let amount = null;
    if (amountRaw !== null && typeof amountRaw !== "undefined" && String(amountRaw).trim() !== "") {
      const n = Number(amountRaw);
      if (!Number.isFinite(n) || n <= 0) return res.status(400).json({ error: "Amount must be greater than 0" });
      amount = Number(n.toFixed(2));
    }

    const payload = {
      type: "churpay_donation",
      churchId: church.id,
      joinCode: church.joinCode,
      fundId: fund.id,
      fundCode: fund.code,
    };
    if (amount !== null) payload.amount = amount;
    const deepLinkBase = String(process.env.APP_DEEP_LINK_BASE || "churpaydemo://give").trim().replace(/\/+$/, "");
    let deepLink = deepLinkBase;
    deepLink = appendQueryParam(deepLink, "joinCode", church.joinCode);
    deepLink = appendQueryParam(deepLink, "fund", fund.code);
    deepLink = appendQueryParam(deepLink, "churchId", church.id);
    deepLink = appendQueryParam(deepLink, "fundId", fund.id);
    deepLink = appendQueryParam(deepLink, "fundCode", fund.code);
    if (amount !== null) deepLink = appendQueryParam(deepLink, "amount", amount);

    const webBase = normalizeWebBaseUrl();
    let webLink = `${webBase}/g/${encodeURIComponent(church.joinCode)}`;
    webLink = appendQueryParam(webLink, "fund", fund.code);
    if (amount !== null) webLink = appendQueryParam(webLink, "amount", amount);
    const qrValue = webLink;

    res.json({
      qr: { value: qrValue, payload },
      qrPayload: payload,
      deepLink,
      webLink,
      church: { id: church.id, name: church.name, joinCode: church.joinCode },
      fund: { id: fund.id, code: fund.code, name: fund.name, active: fund.active },
    });
  } catch (err) {
    console.error("[super/qr] error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/members", requireSuperAdmin, supportFocus("churchId", "search"), async (req, res) => {
  try {
    const search = typeof req.query.search === "string" ? req.query.search.trim() : "";
    const role = typeof req.query.role === "string" ? req.query.role.trim().toLowerCase() : "";
    const churchId = typeof req.query.churchId === "string" && req.query.churchId.trim() ? req.query.churchId.trim() : "";
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 300);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const hasLastActiveAt = await hasColumn("members", "last_active_at").catch(() => false);
    const lastSeenExpr = hasLastActiveAt ? "coalesce(m.last_active_at, m.created_at)" : "m.created_at";

    const where = ["1=1"];
    const params = [];
    let idx = 1;

    if (churchId) {
      where.push(`m.church_id = $${idx}`);
      params.push(churchId);
      idx++;
    }
    if (role) {
      where.push(`lower(m.role) = $${idx}`);
      params.push(role);
      idx++;
    }
    if (search) {
      where.push(`(coalesce(m.full_name, '') ilike $${idx} or coalesce(m.email, '') ilike $${idx} or coalesce(m.phone, '') ilike $${idx} or coalesce(c.name, '') ilike $${idx})`);
      params.push(`%${search}%`);
      idx++;
    }

    const countRow = await db.one(
      `
      select count(*)::int as count
      from members m
      left join churches c on c.id = m.church_id
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        m.id,
        m.full_name as "fullName",
        m.phone,
        m.email,
        m.date_of_birth as "dateOfBirth",
        m.role,
        m.church_id as "churchId",
        c.join_code as "churchJoinCode",
        c.name as "churchName",
        ${hasLastActiveAt ? "m.last_active_at" : "null::timestamptz"} as "lastActiveAt",
        ${lastSeenExpr} as "lastSeenAt",
        coalesce(extract(epoch from (now() - ${lastSeenExpr})), 0)::bigint as "inactiveSeconds",
        coalesce(extract(epoch from (now() - ${lastSeenExpr})) / 31557600.0, 0)::numeric(12,4) as "inactiveYears",
        m.created_at as "createdAt"
      from members m
      left join churches c on c.id = m.church_id
      where ${where.join(" and ")}
      order by m.created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );

    res.json({
      members: rows,
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    console.error("[super/members] error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/members/:memberId/date-of-birth", requireSuperOwner, async (req, res) => {
  try {
    const memberId = req.params.memberId;
    if (!isUuid(memberId)) return res.status(400).json({ error: "Invalid member id" });

    const hasDateOfBirthKey =
      Object.prototype.hasOwnProperty.call(req.body || {}, "dateOfBirth") ||
      Object.prototype.hasOwnProperty.call(req.body || {}, "birthDate") ||
      Object.prototype.hasOwnProperty.call(req.body || {}, "dob");
    if (!hasDateOfBirthKey) {
      return res.status(400).json({ error: "dateOfBirth is required" });
    }

    const rawDob = req.body?.dateOfBirth ?? req.body?.birthDate ?? req.body?.dob;
    const clearRequested = rawDob === null || normalize(rawDob) === "";
    const normalizedDob = clearRequested ? null : normalizeDateOfBirth(rawDob);
    if (!clearRequested && !normalizedDob) {
      return res.status(400).json({ error: "Date of birth must be DD-MM-YYYY or YYYY-MM-DD" });
    }

    const updated = await db.oneOrNone(
      `
      update members
      set date_of_birth = $2, updated_at = now()
      where id = $1
      returning
        id,
        full_name as "fullName",
        phone,
        email,
        role,
        church_id as "churchId",
        date_of_birth as "dateOfBirth",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [memberId, normalizedDob]
    );

    if (!updated) return res.status(404).json({ error: "Member not found" });

    return res.json({ ok: true, member: updated });
  } catch (err) {
    console.error("[super/members/date-of-birth] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/members/:memberId", requireSuperOwner, async (req, res) => {
  try {
    const memberId = req.params.memberId;
    if (!isUuid(memberId)) return res.status(400).json({ error: "Invalid member id" });

    const current = await db.oneOrNone(
      `
      select
        m.id,
        m.full_name as "fullName",
        m.phone,
        m.email,
        m.role,
        m.church_id as "churchId"
      from members m
      where m.id = $1
      limit 1
      `,
      [memberId]
    );
    if (!current) return res.status(404).json({ error: "Member not found" });
    if (String(current.role || "").toLowerCase() === "super") {
      return res.status(403).json({ error: "Super accounts cannot be edited here." });
    }

    const hasFullName = Object.prototype.hasOwnProperty.call(req.body || {}, "fullName");
    const hasPhone = Object.prototype.hasOwnProperty.call(req.body || {}, "phone");
    const hasEmail = Object.prototype.hasOwnProperty.call(req.body || {}, "email");
    const hasChurchId = Object.prototype.hasOwnProperty.call(req.body || {}, "churchId");
    const hasChurchJoinCode = Object.prototype.hasOwnProperty.call(req.body || {}, "churchJoinCode");

    if (!hasFullName && !hasPhone && !hasEmail && !hasChurchId && !hasChurchJoinCode) {
      return res.status(400).json({ error: "No updates supplied" });
    }

    const updates = [];
    const params = [];
    let idx = 1;

    if (hasFullName) {
      const fullName = normalize(req.body?.fullName);
      if (!fullName) return res.status(400).json({ error: "Full name is required" });
      updates.push(`full_name = $${idx++}`);
      params.push(fullName);
    }

    if (hasPhone) {
      const rawPhone = req.body?.phone;
      if (rawPhone === null || normalize(rawPhone) === "") {
        updates.push(`phone = null`);
      } else {
        const phone = normalizePhone(rawPhone);
        if (!phone) return res.status(400).json({ error: "Invalid phone number format" });
        updates.push(`phone = $${idx++}`);
        params.push(phone);
      }
    }

    if (hasEmail) {
      const rawEmail = req.body?.email;
      if (rawEmail === null || normalize(rawEmail) === "") {
        if (String(current.role || "").toLowerCase() === "admin") {
          return res.status(400).json({ error: "Admin accounts must keep an email address." });
        }
        updates.push(`email = null`);
      } else {
        const email = normalizeEmail(rawEmail);
        if (!email) return res.status(400).json({ error: "Invalid email address format" });
        updates.push(`email = $${idx++}`);
        params.push(email);
      }
    }

    if (hasChurchId || hasChurchJoinCode) {
      let nextChurchId = null;
      if (hasChurchId) {
        const rawChurchId = normalize(req.body?.churchId);
        if (rawChurchId) {
          if (!isUuid(rawChurchId)) return res.status(400).json({ error: "Invalid churchId" });
          const church = await db.oneOrNone(`select id from churches where id = $1`, [rawChurchId]);
          if (!church) return res.status(404).json({ error: "Church not found" });
          nextChurchId = church.id;
        }
      } else if (hasChurchJoinCode) {
        const rawJoinCode = normalize(req.body?.churchJoinCode).toUpperCase();
        if (rawJoinCode) {
          const church = await db.oneOrNone(`select id from churches where upper(join_code) = $1`, [rawJoinCode]);
          if (!church) return res.status(404).json({ error: "Church join code not found" });
          nextChurchId = church.id;
        }
      }

      if (
        !nextChurchId &&
        ["admin", "accountant", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "volunteer", "usher", "teacher", "prayer_team_lead", "secretary"].includes(String(current.role || "").toLowerCase())
      ) {
        return res.status(400).json({ error: "Staff roles must belong to a church" });
      }
      if (nextChurchId) {
        if (
          String(current.role || "").toLowerCase() === "admin" &&
          current.churchId &&
          String(current.churchId) !== String(nextChurchId)
        ) {
          const row = await db.one(
            `
            select count(*)::int as count
            from members
            where church_id = $1 and lower(role) = 'admin' and id <> $2
            `,
            [current.churchId, memberId]
          );
          if (Number(row.count || 0) <= 0) {
            return res.status(409).json({ error: "You cannot move the last admin out of this church." });
          }
        }
        // organization_id moves with it: the sync trigger treats it as canonical and would put church_id back.
        updates.push(`church_id = $${idx}`, `organization_id = $${idx++}`);
        params.push(nextChurchId);
      } else if (hasChurchId || hasChurchJoinCode) {
        updates.push(`church_id = null`, `organization_id = null`);
      }
    }

    if (!updates.length) return res.status(400).json({ error: "No updates supplied" });

    params.push(memberId);
    const updated = await db.one(
      `
      update members
      set
        ${updates.join(",\n        ")},
        updated_at = now()
      where id = $${idx}
      returning
        id,
        full_name as "fullName",
        phone,
        email,
        role,
        church_id as "churchId",
        date_of_birth as "dateOfBirth",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      params
    );

    return res.json({ ok: true, member: updated });
  } catch (err) {
    if (err?.code === "23505") {
      return res.status(409).json({ error: "Phone or email already belongs to another member" });
    }
    console.error("[super/members/patch] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.delete("/members/:memberId", requireSuperOwner, async (req, res) => {
  try {
    const memberId = normalize(req.params.memberId);
    if (!isUuid(memberId)) return res.status(400).json({ error: "Invalid member id" });

    const rawMinInactiveYears = Number(req.query.minInactiveYears);
    const minInactiveYears = Number.isFinite(rawMinInactiveYears)
      ? Math.min(Math.max(rawMinInactiveYears, 0), 20)
      : 1;

    const hasLastActiveAt = await hasColumn("members", "last_active_at").catch(() => false);
    const lastSeenExpr = hasLastActiveAt ? "coalesce(m.last_active_at, m.created_at)" : "m.created_at";

    const member = await db.oneOrNone(
      `
      select
        m.id,
        m.full_name as "fullName",
        m.phone,
        m.email,
        m.role,
        m.church_id as "churchId",
        c.name as "churchName",
        ${hasLastActiveAt ? "m.last_active_at" : "null::timestamptz"} as "lastActiveAt",
        ${lastSeenExpr} as "lastSeenAt",
        coalesce(extract(epoch from (now() - ${lastSeenExpr})), 0)::bigint as "inactiveSeconds",
        coalesce(extract(epoch from (now() - ${lastSeenExpr})) / 31557600.0, 0)::numeric(12,4) as "inactiveYears",
        m.created_at as "createdAt"
      from members m
      left join churches c on c.id = m.church_id
      where m.id = $1
      limit 1
      `,
      [memberId]
    );
    if (!member) return res.status(404).json({ error: "Member not found" });

    const role = String(member.role || "member").toLowerCase();
    if (role === "super") {
      return res.status(403).json({ error: "Super accounts cannot be deleted here." });
    }
    if (role !== "member") {
      return res.status(409).json({ error: "Only role=member can be deleted from this action." });
    }

    const inactiveYears = Number(member.inactiveYears || 0);
    if (inactiveYears < minInactiveYears) {
      return res.status(409).json({
        error: `Member must be inactive for at least ${minInactiveYears} year(s) before deletion.`,
        meta: {
          minInactiveYears,
          inactiveYears,
          lastActiveAt: member.lastActiveAt || member.lastSeenAt || null,
        },
      });
    }

    const blockers = {
      paymentIntentsAsPayer: await safeCount(`select count(*)::int as count from payment_intents where member_id = $1`, [memberId]),
      paymentIntentsOnBehalf: await safeCount(
        `select count(*)::int as count from payment_intents where on_behalf_of_member_id = $1`,
        [memberId]
      ),
      transactionsOnBehalf: await safeCount(
        `select count(*)::int as count from transactions where on_behalf_of_member_id = $1`,
        [memberId]
      ),
      recurringGivings: await safeCount(`select count(*)::int as count from recurring_givings where member_id = $1`, [memberId]),
      givingLinksRequested: await safeCount(
        `select count(*)::int as count from giving_links where requester_member_id = $1`,
        [memberId]
      ),
    };

    const hasFinancialHistory = Object.values(blockers).some((value) => Number(value || 0) > 0);
    if (hasFinancialHistory) {
      return res.status(409).json({
        error: "Cannot delete this member because payment history exists. Deactivate the account instead.",
        meta: {
          blockers,
          inactiveYears,
          lastActiveAt: member.lastActiveAt || member.lastSeenAt || null,
        },
      });
    }

    await db.none(`delete from members where id = $1`, [memberId]);

    return res.json({
      ok: true,
      member: {
        id: member.id,
        fullName: member.fullName,
        phone: member.phone,
        email: member.email,
        role: member.role,
        churchId: member.churchId,
        churchName: member.churchName,
      },
      meta: {
        deletedAt: new Date().toISOString(),
        inactiveYears,
        lastActiveAt: member.lastActiveAt || member.lastSeenAt || null,
        minInactiveYears,
      },
    });
  } catch (err) {
    if (err?.code === "23503") {
      return res.status(409).json({ error: "Member cannot be deleted because related records still reference this account." });
    }
    console.error("[super/members/delete] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/members/:memberId/role", requireSuperOwner, async (req, res) => {
  try {
    const memberId = req.params.memberId;
    if (!isUuid(memberId)) return res.status(400).json({ error: "Invalid member id" });

    const role = String(req.body?.role || "")
      .trim()
      .toLowerCase();
    const allowedRoles = new Set([
      "member",
      "admin",
      "accountant",
      "finance",
      "pastor",
      "kids_team",
      "connect_group_leader",
      "comms",
      "volunteer",
      "usher",
      "teacher",
      "prayer_team_lead",
      "secretary",
    ]);
    if (!allowedRoles.has(role)) {
      return res
        .status(400)
        .json({ error: "Role must be one of: member, admin, accountant, finance, pastor, kids_team, connect_group_leader, comms, volunteer, usher, teacher, prayer_team_lead, secretary" });
    }

    const current = await db.oneOrNone(
      `
      select id, role, church_id as "churchId"
      from members
      where id = $1
      limit 1
      `,
      [memberId]
    );
    if (!current) return res.status(404).json({ error: "Member not found" });
    if (String(current.role || "").toLowerCase() === "super") {
      return res.status(403).json({ error: "Super accounts cannot be changed here." });
    }
    if (
      ["admin", "accountant", "finance", "pastor", "kids_team", "connect_group_leader", "comms", "volunteer", "usher", "teacher", "prayer_team_lead", "secretary"].includes(role) &&
      !current.churchId
    ) {
      return res.status(400).json({ error: "Assign member to a church before staff role changes." });
    }
    if (String(current.role || "").toLowerCase() === "admin" && role !== "admin") {
      const row = await db.one(
        `
        select count(*)::int as count
        from members
        where church_id = $1 and lower(role) = 'admin' and id <> $2
        `,
        [current.churchId, memberId]
      );
      if (Number(row.count || 0) <= 0) {
        return res.status(409).json({ error: "You cannot remove the last admin from this church." });
      }
    }

    const updated = await db.one(
      `
      update members
      set role = $2, updated_at = now()
      where id = $1
      returning
        id,
        full_name as "fullName",
        phone,
        email,
        role,
        church_id as "churchId",
        date_of_birth as "dateOfBirth",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [memberId, role]
    );

    return res.json({ ok: true, member: updated });
  } catch (err) {
    console.error("[super/members/role] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/members/:memberId/password-reset", requireSuperAdmin, async (req, res) => {
  try {
    const memberId = req.params.memberId;
    if (!isUuid(memberId)) return res.status(400).json({ error: "Invalid member id" });

    const member = await db.oneOrNone(
      `
      select id, full_name as "fullName", email
      from members
      where id = $1
      limit 1
      `,
      [memberId]
    );
    if (!member) return res.status(404).json({ error: "Member not found" });
    const email = normalizeEmail(member.email);
    if (!email) return res.status(400).json({ error: "Member has no email on file" });

    const challenge = createVerificationChallenge();
    try {
      await db.none(
        `
        update members
        set
          password_reset_token_hash = $2,
          password_reset_code_hash = $3,
          password_reset_expires_at = $4,
          password_reset_sent_at = now(),
          password_reset_used_at = null,
          updated_at = now()
        where id = $1
        `,
        [memberId, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
      );
    } catch (err) {
      // Missing columns (migration not applied yet)
      if (err?.code === "42703") {
        return res.status(503).json({ error: "Password reset upgrade in progress. Please retry shortly." });
      }
      throw err;
    }

    const mail = buildBrandedCodeEmail({
      subject: "Reset your Churpay password",
      recipientName: member.fullName || "there",
      headline: "Password Reset Requested",
      intro: "A Churpay admin requested a password reset for your account.",
      code: challenge.code,
      expiresAt: challenge.expiresAt.toISOString(),
      statusPill: "PASSWORD RESET",
      details: [["Email", email]],
      notes: ["If this was not expected, contact your church admin immediately."],
      webBaseUrl: normalizeWebBaseUrl(),
    });

    const delivery = await sendEmail({ to: email, ...mail });
    await recordSuperAudit(req, {
      action: "member.password_reset_requested",
      targetType: "member",
      targetId: memberId,
      metadata: {
        email,
        fullName: member.fullName || null,
        provider: delivery?.provider || "log",
      },
    });

    return res.json({
      ok: true,
      email,
      expiresAt: challenge.expiresAt.toISOString(),
      provider: delivery?.provider || "log",
    });
  } catch (err) {
    console.error("[super/members/reset] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/settings", requireSuperOwner, async (_req, res) => {
  const analyticsConfig = resolveGoogleAnalyticsConfig();
  res.json({
    settings: {
      environment: process.env.NODE_ENV || "development",
      rateLimits: {
        globalWindowMs: Number(process.env.RATE_LIMIT_WINDOW_MS || 15 * 60 * 1000),
        globalMax: Number(process.env.RATE_LIMIT_MAX || 300),
        authWindowMs: Number(process.env.AUTH_RATE_LIMIT_WINDOW_MS || 15 * 60 * 1000),
        authMax: Number(process.env.AUTH_RATE_LIMIT_MAX || 30),
      },
      webhooks: {
        paymentNotifyUrl:
          process.env.PAYSTACK_NOTIFY_URL || process.env.PAYMENT_NOTIFY_URL || process.env.PAYFAST_NOTIFY_URL || "",
        providerNotifyUrl:
          process.env.PAYSTACK_NOTIFY_URL || process.env.PAYMENT_NOTIFY_URL || process.env.PAYFAST_NOTIFY_URL || "",
        payfastNotifyUrl: process.env.PAYFAST_NOTIFY_URL || "",
      },
      maintenanceMode: process.env.MAINTENANCE_MODE === "1",
      analytics: {
        measurementId: analyticsConfig.measurementId || null,
        propertyId: analyticsConfig.propertyId || null,
        configured: !!analyticsConfig.configured,
      },
      platformTiers: serializePlatformTierCatalog(),
    },
  });
});

router.get("/legal-documents", requireSuperOwner, async (_req, res) => {
  try {
    const rows = await db.manyOrNone(
      `
      select
        doc_key as "key",
        title,
        version,
        updated_by as "updatedBy",
        updated_at as "updatedAt"
      from legal_documents
      order by doc_key asc
      `
    );
    return res.json({ documents: rows, meta: { returned: rows.length } });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Legal documents upgrade in progress. Please retry shortly." });
    }
    console.error("[super/legal-documents] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/legal-documents/:docKey", requireSuperOwner, async (req, res) => {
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
        updated_by as "updatedBy",
        updated_at as "updatedAt"
      from legal_documents
      where doc_key = $1
      `,
      [docKey]
    );
    if (!row) return res.status(404).json({ error: "Document not found" });
    return res.json({ document: row });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Legal documents upgrade in progress. Please retry shortly." });
    }
    console.error("[super/legal-documents] get error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/legal-documents/:docKey", requireSuperOwner, async (req, res) => {
  try {
    const docKey = normalize(req.params.docKey).toLowerCase();
    if (!docKey) return res.status(400).json({ error: "Document key is required" });
    if (!/^[a-z0-9_-]{1,64}$/.test(docKey)) return res.status(400).json({ error: "Invalid document key" });

    const title = normalize(req.body?.title);
    const body = normalize(req.body?.body);
    if (!title) return res.status(400).json({ error: "title is required" });
    if (!body) return res.status(400).json({ error: "body is required" });

    const updatedBy = normalize(req.superAdmin?.email || "super-admin");

    const row = await db.one(
      `
      insert into legal_documents (doc_key, title, body, version, updated_by, created_at, updated_at)
      values ($1, $2, $3, 1, $4, now(), now())
      on conflict (doc_key) do update set
        title = excluded.title,
        body = excluded.body,
        version = legal_documents.version + 1,
        updated_by = excluded.updated_by,
        updated_at = now()
      returning
        doc_key as "key",
        title,
        body,
        version,
        updated_by as "updatedBy",
        updated_at as "updatedAt"
      `,
      [docKey, title, body, updatedBy]
    );

    return res.json({ ok: true, document: row });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Legal documents upgrade in progress. Please retry shortly." });
    }
    console.error("[super/legal-documents] patch error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/audit-logs", requireSuperOwner, async (req, res) => {
  try {
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 300);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const isOwner = superAdminRole(req) === "OWNER";
    const where = [];
    const params = [];
    let idx = 1;

    if (!isOwner) {
      where.push(`lower(actor_email) = lower($${idx})`);
      params.push(superAdminEmail(req));
      idx += 1;
    }

    const whereSql = where.length ? `where ${where.join(" and ")}` : "";
    const rows = await db.manyOrNone(
      `
      select
        id,
        actor_email as actor,
        actor_role as "actorRole",
        action,
        target_type as "targetType",
        target_id as "targetId",
        church_id as "churchId",
        metadata,
        created_at as "createdAt"
      from super_audit_logs
      ${whereSql}
      order by created_at desc
      limit $${idx} offset $${idx + 1}
      `,
      [...params, limit, offset]
    );
    let childSecurityRows = [];
    try {
      childSecurityRows = await db.manyOrNone(
        `
        select
          ('church-life:' || l.id::text) as id,
          coalesce(actor.full_name, actor.member_id, l.actor_role, 'church staff') as actor,
          coalesce(l.actor_role, 'church') as "actorRole",
          l.action,
          l.entity_type as "targetType",
          coalesce(l.entity_ref, l.entity_id::text) as "targetId",
          l.church_id as "churchId",
          ch.name as "churchName",
          l.meta_json as metadata,
          l.created_at as "createdAt"
        from church_life_audit_logs l
        left join churches ch on ch.id = l.church_id
        left join members actor on actor.id = l.actor_member_id
        where l.action in (
          'CHILD_CHECKIN_CREATED',
          'CHILD_PICKUP_COMPLETED',
          'CHILD_PICKUP_QR_INVALID',
          'CHILD_PICKUP_QR_REUSED',
          'CHILD_PICKUP_ALREADY_COMPLETED'
        )
        order by l.created_at desc
        limit $1
        `,
        [limit]
      );
    } catch (childAuditErr) {
      if (childAuditErr?.code !== "42P01" && childAuditErr?.code !== "42703") {
        console.error("[super/audit-logs] child security audit merge error", childAuditErr?.message || childAuditErr);
      }
    }
    let childMessageRows = [];
    try {
      childMessageRows = await db.manyOrNone(
        `
        select
          ('child-message:' || l.id::text) as id,
          coalesce(m.full_name, m.member_id, 'parent') as actor,
          'parent' as "actorRole",
          ('CHILD_MESSAGE_' || l.status) as action,
          l.channel as "targetType",
          coalesce(l.template_key, l.provider_message_id, l.channel) as "targetId",
          l.church_id as "churchId",
          ch.name as "churchName",
          jsonb_build_object(
            'channel', l.channel,
            'templateKey', l.template_key,
            'status', l.status,
            'providerMessageId', l.provider_message_id,
            'providerError', l.provider_error,
            'memberPk', l.member_pk,
            'toPhoneMasked',
              case
                when l.to_phone is null then null
                else left(regexp_replace(l.to_phone, '[^0-9]+', '', 'g'), 3) || '***' || right(regexp_replace(l.to_phone, '[^0-9]+', '', 'g'), 4)
              end
          ) as metadata,
          l.sent_at as "createdAt"
        from church_message_log l
        left join churches ch on ch.id = l.church_id
        left join members m on m.id = l.member_pk and m.church_id = l.church_id
        where l.template_key in (
          'pickup_collected_notice',
          'pickup_collected',
          'pickup_ready',
          'pickup_code',
          'checkin_confirm'
        )
        order by l.sent_at desc
        limit $1
        `,
        [limit]
      );
    } catch (childMessageErr) {
      if (childMessageErr?.code !== "42P01" && childMessageErr?.code !== "42703") {
        console.error("[super/audit-logs] child message audit merge error", childMessageErr?.message || childMessageErr);
      }
    }
    const mergedRows = [...rows, ...childSecurityRows, ...childMessageRows]
      .sort((a, b) => String(b.createdAt || "").localeCompare(String(a.createdAt || "")))
      .slice(0, limit);
    return res.json({
      logs: mergedRows,
      meta: {
        returned: mergedRows.length,
        limit,
        offset,
        scope: isOwner ? "all" : "own",
        childSecurityReturned: childSecurityRows.length,
        childMessagesReturned: childMessageRows.length,
      },
    });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.json({
        logs: [
          {
            id: "seed-1",
            actor: "system",
            actorRole: "SYSTEM",
            action: "Super audit log migration pending",
            createdAt: new Date().toISOString(),
          },
        ],
        meta: { returned: 1, scope: "fallback" },
      });
    }
    console.error("[super/audit-logs] list error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.use(createSupportRepliesRouter({db,requireSuperAdmin}));
router.use(createOnboardingDocumentAsksRouter({ requireSuperAdmin, recordSuperAudit })); // "this document is not okay" (2026-11-20)
router.use(createSalesCrmRouter({ db, requireSuperRole }));
router.use(createFinanceRouter({ db, requireSuperRole }));
router.use(createBoardRouter({ db, requireSuperRole })); // the owner's Board (2026-10-10)
router.use(createKidBandsRouter({ db, requireSuperRole })); // Growth › Kids bands (2026-10-28)
router.use(createCardGivingRouter({ db, requireSuperRole })); // Growth › Card giving (2026-11-06)
router.use(createAppStatsRouter({ db, requireSuperRole })); // Growth › App: downloads and app use (2026-10-15)
router.use(createTodayRouter({ db, requireSuperRole }));
router.use(createOwnerTodosRouter({ db, requireSuperRole })); // Pulse › Your list (2026-10-19)
router.use(createHrRouter({ db, requireSuperRole }));
router.use(createStaffRouter({ db, requireSuperRole }));
router.use(createDriftRouter({ db, requireSuperRole }));
router.use(createBroadcastRouter({ db, requireSuperRole }));
router.use(createCompanyRouter({ db, requireSuperRole }));
router.use(createStreamRouter({ requireSuperRole }));
// CHUR AI use for the owner (2026-10-01, before pricing it): answers and tokens this month and last, by church, with
// each church's monthly allowance; Churpay's own portals as one line. Demo churches are listed but flagged.
router.get("/ai/usage", requireSuperRole("OWNER"), async (req, res) => {
  try {
    const month = "(date_trunc('month', now() at time zone 'Africa/Johannesburg') at time zone 'Africa/Johannesburg')";
    const rows = await db.manyOrNone(
      `select u.church_id as "churchId", c.name as "churchName", coalesce(c.is_demo, false) as "isDemo",
              c.platform_fee_tier, c.chur_ai_allowance_override,
              count(*) filter (where u.created_at >= ${month})::int as "thisMonth",
              count(*) filter (where u.created_at < ${month})::int as "lastMonth",
              coalesce(sum(u.input_tokens) filter (where u.created_at >= ${month}), 0)::bigint as "inputTokens",
              coalesce(sum(u.output_tokens) filter (where u.created_at >= ${month}), 0)::bigint as "outputTokens"
         from chur_ai_usage u
         left join churches c on c.id = u.church_id
        where u.created_at >= ${month} - interval '1 month'
        group by u.church_id, c.name, c.is_demo, c.platform_fee_tier, c.chur_ai_allowance_override
        order by "thisMonth" desc, "lastMonth" desc
        limit 200`
    );
    const churches = rows.map((r) => ({
      churchId: r.churchId, churchName: r.churchId ? r.churchName || "Unknown church" : "Churpay team (owner, support, sales)", isDemo: r.isDemo,
      thisMonth: r.thisMonth, lastMonth: r.lastMonth, inputTokens: Number(r.inputTokens), outputTokens: Number(r.outputTokens),
      limit: r.churchId ? churAiAllowanceFor(r) : null,
    }));
    const sum = (k) => churches.reduce((t, r) => t + Number(r[k] || 0), 0);
    return res.json({ churches, totals: { thisMonth: sum("thisMonth"), lastMonth: sum("lastMonth"), inputTokens: sum("inputTokens"), outputTokens: sum("outputTokens") } });
  } catch (err) {
    if (err?.code === "42P01") return res.json({ churches: [], totals: { thisMonth: 0, lastMonth: 0, inputTokens: 0, outputTokens: 0 } });
    console.error("[super/ai/usage]", err?.message || err);
    return res.status(500).json({ error: "Could not read CHUR AI usage." });
  }
});
// CHUR AI for the owner, support and sales portals: each asks as itself and sends only what it has loaded.
router.post("/ai/ask", requireSuperRole("OWNER", "SUPPORT", "SALES"), async (req, res) => {
  const role = String(req.superAdmin?.superRole || "OWNER").toLowerCase();
  // a rep switched off in Sales team stops at once, like every CRM route (their token lives 12 hours)
  if (role === "sales") {
    const rep = await loadSalesRepForSignIn(req.superAdmin?.email).catch(() => null);
    if (!rep?.active) return res.status(403).json({ error: "This sales account is no longer active." });
  }
  return churAiHandler(role === "owner" ? "super" : role, superSafetyIdentifier)(req, res);
});

export default router;
