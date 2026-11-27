import { recordError } from "./error-tracking.js";
import { cleanCashAmount, claimCashGiftTap, answerRepeatedCashTap } from "./cash-gift-taps.js";
import { publicGiftBranchId } from "./church-branches.js";
import { buildSubscriptionInvoicePdf, getSubscriptionInvoice, verifySubscriptionInvoiceToken } from "./subscription-invoices.js";
import express from "express";
import { db } from "./db.js";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import { ensureUniqueJoinCode, joinCodePrefixFromChurchName, normalizeJoinCode } from "./join-code.js";
import { superEmailFromRequest, verifyGivingHandoffToken } from "./auth.js";
import { sendEmail } from "./email-delivery.js";
import { confirmEmailCheck, hasEmailProof, startEmailCheck } from "./onboarding-email-check.js";
import { sendSignupVerifiedNotice } from "./onboarding-verified-notice.js";
import { createNotification } from "./notifications.js";
import {
  createVerificationChallenge,
  verificationCodeMatches,
  verificationExpired,
  verificationTokenMatches,
} from "./email-verification.js";
import { encryptSecret, hasSecretEncryptionKey, maskSecret } from "./secrets-crypto.js";
import { upsertChurchDonor } from "./church-donors.js";
import {
  DEFAULT_PAYMENT_PROVIDER,
  PaymentGatewayFactory,
  buildCheckoutPaymentMethodCapabilities,
  resolveCheckoutPaymentMethod,
} from "./payments/index.js";
import { applyPaymentEvent } from "./payments/apply-payment-event.js";
import {
  PLATFORM_FEE_CAP,
  platformFeeFixedFor,
  platformFeeFor,
  readPlatformFeeConfig,
  readPlatformFeeConfigForTier,
  resolveChurchPlatformFeeConfig,
} from "./platform-fees.js";
import { cardFeeCoverFor, wantsCardFeeCover } from "./card-fee-cover.js";
import { cleanOnboardingLook, loadChurchLook } from "./church-look.js";
import {
  buildBookDemoAdminEmail,
  buildBookDemoCustomerEmail,
  resolveBookDemoDetails,
} from "./book-demo-email.js";
import { buildBrandedCodeEmail, buildBrandedInfoEmail } from "./email-branding.js";
import { validateChurchSettlementAccountName } from "./settlement-kyb.js";
import { listPaystackBanks } from "./paystack-church.js";
import { normalizeRegistrationNumber, normalizeSaIdNumber, checkChurchBankAccount, autoCheckOnboardingBank } from "./onboarding-checks.js";
import { resolveExistingChurchMemberByContact } from "./public-giving-member-link.js";
import { platformTierSupportsAdvancedFinance } from "./platform-features.js";
import { normalizeChurchServiceSchedule } from "./church-service-schedule.js";
import { busyDemoSlots } from "./sales-calendar.js";
import { openSignupHandoff } from "./sales-rep-tools.js";
import { salesSignupHook } from "./sales-signup-email.js";

const router = express.Router();

const DEFAULT_SUPERADMIN_CUT_PCT = 1.0;
const DEFAULT_CASH_RECORD_FEE_ENABLED = false;
const DEFAULT_CASH_RECORD_FEE_RATE = 0.0075;
const FORM_PAYMENT_SOURCE = "FORM_PAYMENT";
// Onboarding documents are base64-encoded in JSON, so payload size is larger than raw files.
// Keep per-document size capped, but allow enough JSON headroom for two documents + metadata.
const MAX_ONBOARDING_DOC_BYTES = 10 * 1024 * 1024;
const MAX_JOB_CV_BYTES = 8 * 1024 * 1024;
const ONBOARDING_JSON_LIMIT = String(process.env.ONBOARDING_JSON_LIMIT || "50mb");
const onboardingJsonParser = express.json({ limit: ONBOARDING_JSON_LIMIT });
const DEFAULT_BOOK_DEMO_NOTIFY_EMAIL = "super@churpay.com";
const DEFAULT_ONBOARDING_NOTIFY_EMAILS = ["super@churpay.com", "support@churpay.com"];
const BOOK_DEMO_ACTIVE_STATUSES = new Set(["BOOKED", "CONFIRMED"]);
const ONBOARDING_SUBSCRIPTION_PLAN_CODES = new Set([
  "STARTER_FREE",
  "GROWTH_MONTHLY",
  "GROWTH_ANNUAL",
  "CHURCH_PLUS_MONTHLY",
  "CHURCH_PLUS_ANNUAL",
]);
const ONBOARDING_CHURCH_SIZE_CATEGORIES = new Map([
  ["0_99", "0-99 people (including children)"],
  ["100_499", "100-499 people"],
  ["500_PLUS", "500+ people"],
]);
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

router.get("/platform-stats", async (_req, res) => {
  try {
    // the sales demo church (is_demo) is seeded showroom data: it never counts toward the public figures
    const row = await db.one(
      `with demo as (select id from churches where coalesce(is_demo, false) = true)
       select
         coalesce((
           select sum(coalesce(t.amount, 0))::numeric
           from transactions t
           left join payment_intents pi on pi.id = t.payment_intent_id
           where t.church_id not in (select id from demo)
             and upper(coalesce(
             pi.status,
             case
               when t.provider in ('payfast', 'simulated', 'manual', 'cash') then 'PAID'
               when t.provider is null then 'PAID'
               else upper(t.provider)
             end
           )) in ('PAID', 'CONFIRMED', 'COMPLETED')
         ), 0) as giving_processed,
         coalesce((
           select count(*)::int
           from members m
           where coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
             and (m.church_id is null or m.church_id not in (select id from demo))
         ), 0) as members_managed,
         coalesce(
           (
             select avg(ar.total_attendance)::numeric
             from church_attendance_records ar
             where ar.total_attendance > 0
               and ar.church_id not in (select id from demo)
               and ar.service_date >= current_date - interval '12 weeks'
           ),
           (
             select avg(checkins.checkin_count)::numeric
             from (
               select count(*)::numeric as checkin_count
               from church_checkins ci
               where ci.checked_in_at >= now() - interval '12 weeks'
                 and ci.church_id not in (select id from demo)
               group by ci.church_id, ci.service_id
             ) checkins
           ),
           0
         ) as avg_weekly_attendance`
    );

    const avgAttendance = Math.round(Number(row.avg_weekly_attendance || 0));
    res.set("Cache-Control", "public, max-age=300");
    res.json({
      stats: [
        {
          key: "givingProcessed",
          value: formatCompactRand(row.giving_processed),
          amount: Number(row.giving_processed || 0),
          format: "zarCompact",
          label: "Giving processed",
        },
        {
          key: "membersManaged",
          value: formatCompactNumber(row.members_managed),
          amount: Number(row.members_managed || 0),
          format: "compact",
          label: "Members managed",
        },
        {
          key: "avgWeeklyAttendance",
          value: formatCompactNumber(avgAttendance),
          amount: avgAttendance,
          format: "compact",
          label: "Avg. weekly attendance",
        },
        {
          key: "southAfricanBuilt",
          value: "100%",
          amount: 100,
          format: "percent",
          label: "South African built",
        },
      ],
      generatedAt: new Date().toISOString(),
    });
  } catch (err) {
    console.error("platform stats failed", err);
    res.status(500).json({ error: "platform_stats_failed" });
  }
});

/** Sends an image stored as a data URL (church logo, shop photo) as real image bytes, cached, so the website can
 * reference it by URL instead of inlining base64. An http(s) logo just redirects. */
const STORED_IMAGE_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
function sendStoredImage(res, value, fallbackStatus = 404) {
  const raw = String(value || "").trim();
  if (!raw) return res.status(fallbackStatus).end();
  if (/^https?:\/\//i.test(raw)) return res.redirect(302, raw);
  const match = /^data:(image\/[a-z0-9.+-]+);base64,(.+)$/i.exec(raw);
  if (!match) return res.status(fallbackStatus).end();
  const bytes = Buffer.from(match[2], "base64");
  res.set("Content-Type", match[1]);
  res.set("Cache-Control", "public, max-age=86400");
  res.set("Content-Length", String(bytes.length));
  return res.end(bytes);
}

router.get("/churches/:churchId/logo", async (req, res) => {
  try {
    const id = String(req.params.churchId || "").trim();
    if (!STORED_IMAGE_ID.test(id)) return res.status(404).end();
    const row = await db.oneOrNone(`select logo_url from churches where id=$1`, [id]);
    return sendStoredImage(res, row?.logo_url);
  } catch (err) {
    console.error("[public/churches/logo] error", err?.message || err);
    return res.status(500).end();
  }
});

router.get("/fundraising-shop/items/:itemId/photo", async (req, res) => {
  try {
    const id = String(req.params.itemId || "").trim();
    if (!STORED_IMAGE_ID.test(id)) return res.status(404).end();
    const row = await db.oneOrNone(`select photo_url, photo_urls from project_items where id=$1 and status <> 'ARCHIVED'`, [id]);
    const first = Array.isArray(row?.photo_urls) && row.photo_urls.length ? row.photo_urls[0] : row?.photo_url;
    return sendStoredImage(res, first);
  } catch (err) {
    console.error("[public/shop/photo] error", err?.message || err);
    return res.status(500).end();
  }
});

/** Every church on Churpay, newest first, with paging and a name/join-code search.
 * A church without a logo is still listed — the site shows its initial — and the logo itself is fetched by URL
 * from /churches/:id/logo rather than inlined, so this response stays small however many churches there are. */
// One church for someone about to visit (the app's sign-in "This Sunday" card, founder 2026-09-29): where it is, how to
// reach it and its next services from the real service list, in South African time. It used to show the times saved
// on the phone at the last sign-in, and a made-up 09:00 when there were none.
router.get("/churches/:churchId/visit", async (req, res) => {
  try {
    const churchId = String(req.params.churchId || "").trim();
    if (!/^[0-9a-f-]{36}$/i.test(churchId)) return res.status(404).json({ error: "Church not found" });
    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode",
              nullif(trim(concat_ws(', ', nullif(trim(address_line1), ''), nullif(trim(address_line2), ''))), '') as "street",
              nullif(trim(city), '') as "city", nullif(trim(province), '') as "province", nullif(trim(postal_code), '') as "postalCode",
              nullif(trim(contact_phone), '') as "phone", nullif(trim(contact_email), '') as "email"
         from churches where id = $1 and coalesce(active, true) = true`,
      [churchId]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });
    const services = await db.manyOrNone(
      `select service_name as "serviceName", service_date::text as "serviceDate",
              to_char(starts_at at time zone 'Africa/Johannesburg', 'HH24:MI') as "startTime",
              nullif(trim(location), '') as "location", coalesce(is_online, false) as "isOnline"
         from church_services
        where church_id = $1 and coalesce(published, true) = true
          and service_date >= (now() at time zone 'Africa/Johannesburg')::date
          and service_date <= (now() at time zone 'Africa/Johannesburg')::date + 14
        order by service_date, starts_at
        limit 6`,
      [churchId]
    );
    // the church's own look (cover, where it is held, welcome line) so the sign-in screen opens with the same
    // church top as member Home (founder 2026-11-11: "the login screen also", "uniformity is the order of the day")
    const look = await loadChurchLook(db, churchId).catch(() => null);
    res.set("Cache-Control", "public, max-age=300");
    return res.json({ church, services, look: look ? { coverUrl: look.coverUrl, coverFocus: look.coverFocus, welcomeLine: look.welcomeLine } : null });
  } catch (err) {
    console.error("[public/churches/visit] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load church" });
  }
});

router.get("/churches", async (req, res) => {
  try {
    const query = normalize(req.query?.q || req.query?.query || "");
    const limitRaw = Number(req.query?.limit || 24);
    const offsetRaw = Number(req.query?.offset || 0);
    const limit = Number.isFinite(limitRaw) ? Math.max(1, Math.min(60, Math.floor(limitRaw))) : 24;
    const offset = Number.isFinite(offsetRaw) ? Math.max(0, Math.floor(offsetRaw)) : 0;
    const like = query ? `%${query}%` : null;

    // The demo church is a sales showroom and never appears in a public list (founder rule).
    const where = `where coalesce(active, true) = true
        and coalesce(is_demo, false) = false
        and ($1::text is null or name ilike $1 or join_code ilike $1)`;
    // Where to find the church and its next service (founder 2026-09-29: the directory used to offer only Give).
    // Address only, no phone or email (founder 2026-10-07: "remove contact details of churches leave only addresses").
    const rows = await db.manyOrNone(
      `
      select
        c.id,
        c.name,
        c.join_code as "joinCode",
        (nullif(trim(coalesce(c.logo_url, '')), '') is not null) as "hasLogo",
        c.created_at as "createdAt",
        nullif(trim(concat_ws(', ', nullif(trim(c.address_line1), ''), nullif(trim(c.address_line2), ''))), '') as "street",
        nullif(trim(c.city), '') as "city",
        nullif(trim(c.province), '') as "province",
        nxt."serviceName" as "nextServiceName",
        nxt."serviceDate" as "nextServiceDate",
        nxt."startTime" as "nextServiceTime"
      from churches c
      left join lateral (
        select s.service_name as "serviceName", s.service_date::text as "serviceDate",
               to_char(s.starts_at at time zone 'Africa/Johannesburg', 'HH24:MI') as "startTime"
        from church_services s
        where s.church_id = c.id and coalesce(s.published, true) = true and s.service_date >= (now() at time zone 'Africa/Johannesburg')::date
        order by s.service_date, s.starts_at
        limit 1
      ) nxt on true
      ${where.replace(/\b(active|is_demo|name|join_code)\b/g, "c.$1")}
      order by c.created_at desc nulls last, c.name asc
      limit $2 offset $3
      `,
      [like, limit, offset]
    );
    const total = await db.one(`select count(*)::int as count from churches ${where}`, [like]);

    res.set("Cache-Control", "public, max-age=120");
    return res.json({
      churches: rows,
      meta: { count: total.count, limit, offset, returned: rows.length, query },
    });
  } catch (err) {
    console.error("[public/churches] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load churches" });
  }
});

router.get("/churches/logos", async (req, res) => {
  try {
    const limitRaw = Number(req.query?.limit || 18);
    const limit = Math.min(Math.max(Number.isFinite(limitRaw) ? Math.round(limitRaw) : 18, 1), 48);
    const rows = await db.manyOrNone(
      `
      select id, name, logo_url, join_code, created_at
      from churches
      where nullif(trim(coalesce(logo_url, '')), '') is not null
      order by created_at desc nulls last, name asc
      limit $1
      `,
      [limit]
    );
    res.set("Cache-Control", "public, max-age=300");
    return res.json({
      churches: rows.map((row) => ({
        id: row.id,
        name: row.name,
        logoUrl: row.logo_url,
        joinCode: row.join_code || null,
      })),
    });
  } catch (err) {
    console.error("[public/churches/logos] error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load church logos" });
  }
});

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

const REQUIRED_CHURCH_FUNDS = [
  { code: "general", name: "General Offering" },
  { code: "tithe", name: "Tithe" },
];
const ONBOARDING_LAUNCH_FUNDS = [
  ...REQUIRED_CHURCH_FUNDS,
  { code: "building", name: "Building fund" },
  { code: "missions", name: "Missions" },
  { code: "welfare", name: "Welfare" },
];
const ONBOARDING_LAUNCH_FUND_CODES = new Set(ONBOARDING_LAUNCH_FUNDS.map((fund) => fund.code));

async function ensureRequiredChurchFunds(churchId) {
  const normalizedChurchId = normalize(churchId);
  if (!normalizedChurchId) return;

  for (const fund of REQUIRED_CHURCH_FUNDS) {
    await db.none(
      `insert into funds (church_id, code, name, active)
       values ($1, $2, $3, true)
       on conflict (church_id, code)
       do update set
         active=true,
         name=case
           when nullif(trim(coalesce(funds.name, '')), '') is null
             or lower(trim(coalesce(funds.name, ''))) in ('general giving', 'general')
           then excluded.name
           else funds.name
         end`,
      [normalizedChurchId, fund.code, fund.name]
    );
  }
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
let onboardingColumnsPromise = null;

function normalize(value) {
  return String(value || "").trim();
}

function formatCompactNumber(value) {
  const amount = Number(value || 0);
  if (!Number.isFinite(amount) || amount <= 0) return "0";
  if (amount >= 1_000_000) return `${(amount / 1_000_000).toFixed(1).replace(/\.0$/, "")}M+`;
  if (amount >= 1_000) return `${Math.floor(amount / 1_000)}k+`;
  return String(Math.round(amount));
}

function formatCompactRand(value) {
  const amount = Number(value || 0);
  if (!Number.isFinite(amount) || amount <= 0) return "R 0";
  if (amount >= 1_000_000) return `R ${(amount / 1_000_000).toFixed(1).replace(/\.0$/, "")}M+`;
  if (amount >= 1_000) return `R ${Math.floor(amount / 1_000)}k+`;
  return `R ${Math.round(amount).toLocaleString("en-ZA")}`;
}

function isUuid(value) {
  const v = normalize(value);
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(v);
}

async function resolvePublicGivingProject({ churchId, fundId, projectId = "", projectSlug = "" } = {}) {
  const normalizedProjectId = normalize(projectId);
  const normalizedProjectSlug = normalize(projectSlug).toLowerCase();
  if (!normalizedProjectId && !normalizedProjectSlug) return null;
  if (normalizedProjectId && !isUuid(normalizedProjectId)) {
    throw Object.assign(new Error("Project is no longer available for giving"), { status: 400 });
  }
  const project = await db.oneOrNone(
    `
    select id, title, slug
    from church_projects
    where church_id = $1
      and fund_id = $2
      and upper(coalesce(status, 'DRAFT')) = 'APPROVED'
      and upper(coalesce(visibility, 'PUBLIC')) = 'PUBLIC'
      and (starts_at is null or starts_at <= now())
      and (ends_at is null or ends_at >= now())
      and (
        ($3 <> '' and id::text = $3)
        or ($4 <> '' and lower(slug) = $4)
      )
    limit 1
    `,
    [churchId, fundId, normalizedProjectId, normalizedProjectSlug]
  );
  if (!project) {
    throw Object.assign(new Error("Project is no longer available for giving"), { status: 400 });
  }
  return project;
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
  if (key === "STARTER" || key === "STARTER_FREE" || key === "FREE") return "STARTER_FREE";
  if (key === "ANNUAL" || key === "YEARLY" || key === "GROWTH_ANNUAL") return "GROWTH_ANNUAL";
  if (key === "CHURCH_PLUS_ANNUAL" || key === "CHURCHPLUS_ANNUAL") return "CHURCH_PLUS_ANNUAL";
  if (key === "CHURCH_PLUS_MONTHLY" || key === "CHURCHPLUS_MONTHLY" || key === "CHURCH_PLUS") return "CHURCH_PLUS_MONTHLY";
  return "GROWTH_MONTHLY";
}

function onboardingSubscriptionPlanLabel(planCode) {
  const code = normalizeOnboardingSubscriptionPlanCode(planCode);
  if (code === "STARTER_FREE") return "Starter Free";
  if (code === "GROWTH_ANNUAL") return "Growth Annual trial, then R7,499/year";
  if (code === "CHURCH_PLUS_MONTHLY") return "Church+ trial, then R2,249/month";
  if (code === "CHURCH_PLUS_ANNUAL") return "Church+ trial, then R22,499/year";
  return "Growth trial, then R749/month";
}

function onboardingSubscriptionPlanForChurchSize(category, planCode) {
  const sizeCategory = normalizeOnboardingChurchSizeCategory(category);
  const code = normalizeOnboardingSubscriptionPlanCode(planCode);
  if (sizeCategory === "0_99") return "STARTER_FREE";
  if (sizeCategory === "500_PLUS") {
    return code === "CHURCH_PLUS_ANNUAL" ? "CHURCH_PLUS_ANNUAL" : "CHURCH_PLUS_MONTHLY";
  }
  return code === "GROWTH_ANNUAL" ? "GROWTH_ANNUAL" : "GROWTH_MONTHLY";
}

function normalizeOnboardingChurchSizeCategory(value) {
  const key = normalize(value)
    .toUpperCase()
    .replace(/\+/g, "_PLUS")
    .replace(/[\s-]+/g, "_");
  if (key === "0_99" || key === "0_TO_99" || key === "STARTER") return "0_99";
  if (key === "100_499" || key === "100_TO_499" || key === "GROWTH") return "100_499";
  if (key === "500_PLUS" || key === "500_" || key === "CHURCH_PLUS" || key === "CHURCHPLUS") return "500_PLUS";
  return "";
}

function onboardingChurchSizeCategoryLabel(value) {
  const category = normalizeOnboardingChurchSizeCategory(value);
  return ONBOARDING_CHURCH_SIZE_CATEGORIES.get(category) || "";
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

function parseNotificationEmailList(value) {
  const seen = new Set();
  return String(value || "")
    .split(/[,\s;]+/g)
    .map((item) => validateEmail(item))
    .filter(Boolean)
    .filter((item) => {
      if (seen.has(item)) return false;
      seen.add(item);
      return true;
    });
}

function resolveOnboardingNotificationRecipients() {
  return parseNotificationEmailList(
    [
      process.env.ONBOARDING_NOTIFICATION_EMAILS,
      process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS,
      process.env.SUPER_ADMIN_EMAIL,
      process.env.SUPPORT_EMAIL,
      ...DEFAULT_ONBOARDING_NOTIFY_EMAILS,
    ]
      .filter(Boolean)
      .join(",")
  );
}

async function sendChurchOnboardingInternalNotification({
  requestId,
  churchName,
  requestedJoinCode,
  adminFullName,
  adminEmail,
  adminPhone,
  churchSizeCategory,
  subscriptionPlanCode,
  paystackConnectRequested,
  settlementBankName,
  settlementAccountNumber,
  emailVerified = false,
} = {}) {
  const recipients = resolveOnboardingNotificationRecipients();
  if (!recipients.length) return { ok: false, skipped: true, reason: "no_recipients" };

  const actionUrl = `${normalizeApiBaseUrl()}/super/onboarding`;
  const mail = buildBrandedInfoEmail({
    subject: `New Churpay onboarding: ${churchName || "Church"}`,
    recipientName: "Churpay team",
    headline: "New Church Onboarding",
    intro: emailVerified
      ? `${churchName || "A church"} submitted onboarding and has verified its admin email. It is ready to review.`
      : `${churchName || "A church"} submitted onboarding and is waiting for admin email verification.`,
    statusPill: "NEW ONBOARDING",
    details: [
      ["Church", churchName || "Church"],
      requestedJoinCode ? ["Requested join code", requestedJoinCode] : null,
      ["Request ID", String(requestId || "").trim()],
      adminFullName ? ["Admin", adminFullName] : null,
      adminEmail ? ["Admin email", adminEmail] : null,
      adminPhone ? ["Admin phone", adminPhone] : null,
      onboardingChurchSizeCategoryLabel(churchSizeCategory)
        ? ["Church size", onboardingChurchSizeCategoryLabel(churchSizeCategory)]
        : null,
      ["Selected plan", onboardingSubscriptionPlanLabel(subscriptionPlanCode)],
      ["Payment setup", paystackConnectRequested ? "Direct settlement requested" : "Not requested"],
      paystackConnectRequested && settlementBankName ? ["Settlement bank", settlementBankName] : null,
      paystackConnectRequested && settlementAccountNumber ? ["Account last 4", String(settlementAccountNumber).slice(-4)] : null,
      ["Admin email status", emailVerified ? "Verified" : "Verification pending"],
    ].filter(Boolean),
    notes: ["Open Super Onboarding to monitor verification, FICA documents, bank proof, and approval readiness."],
    actionLabel: "Open Super Onboarding",
    actionUrl,
    webBaseUrl: normalizeWebBaseUrl(),
  });

  const deliveries = await Promise.allSettled(recipients.map((to) => sendEmail({ to, ...mail })));
  const failed = deliveries.filter((result) => result.status === "rejected");
  if (failed.length) {
    failed.forEach((result) => {
      console.error("[public/church-onboarding] internal notification failed", result.reason?.message || result.reason);
    });
  }
  return { ok: failed.length === 0, recipients, failed: failed.length };
}

// The owner's "ready to review" email, the moment a church verifies its sign-up email (onboarding-verified-notice.js).
async function notifyOwnerSignupVerified(requestId) {
  try {
    const row = await db.oneOrNone(
      `select id, church_name, requested_join_code, admin_full_name, admin_email, admin_phone, admin_email_verified_at,
              to_jsonb(r)->>'subscription_plan_code' as plan_code
       from church_onboarding_requests r where id = $1`,
      [requestId]
    );
    if (!row) return { ok: false, skipped: true };
    return await sendSignupVerifiedNotice({
      row,
      recipients: resolveOnboardingNotificationRecipients(),
      reviewUrl: `${normalizeApiBaseUrl()}/super/onboarding`,
      webBaseUrl: normalizeWebBaseUrl(),
      planLabel: row.plan_code ? onboardingSubscriptionPlanLabel(row.plan_code) : "",
      buildEmail: buildBrandedInfoEmail,
      sendEmail,
    });
  } catch (err) {
    console.error("[public/church-onboarding] email-verified notice failed", err?.message || err);
    return { ok: false };
  }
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

function normalizeSlug(value, fallback = "form") {
  const slug = normalize(value || fallback)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
  return slug || fallback;
}

function normalizeFormStatus(value, fallback = "SUBMITTED") {
  const status = normalize(value).toUpperCase();
  return ["SUBMITTED", "PAYMENT_REVIEW", "CONFIRMED", "REJECTED", "CANCELLED"].includes(status) ? status : fallback;
}

function normalizePaymentStatus(value, fallback = "NOT_REQUIRED") {
  const status = normalize(value).toUpperCase();
  return ["NOT_REQUIRED", "PENDING", "PROOF_UPLOADED", "PAID", "FAILED", "REFUNDED"].includes(status) ? status : fallback;
}

function normalizeFormCurrency(value) {
  const currency = normalize(value).toUpperCase().replace(/[^A-Z]/g, "").slice(0, 3);
  return currency || "ZAR";
}

const PUBLIC_FORM_FIELD_TYPES = ["text", "textarea", "select", "radio", "checkboxes", "grid", "scale", "checkbox", "number", "date", "email", "phone", "file"];
const MAX_FORM_ANSWER_FILE_BYTES = 8 * 1024 * 1024;
const MAX_FORM_ANSWER_FILES = 5;

/* A question with showIf is only asked when another question's answer matches its value. */
function formFieldVisible(field, answers) {
  if (!field?.showIf?.field) return true;
  const current = answers?.[field.showIf.field];
  const wanted = normalize(field.showIf.value).toLowerCase();
  if (Array.isArray(current)) return current.some((entry) => normalize(entry).toLowerCase() === wanted);
  if (current && typeof current === "object") return false;
  return normalize(current).toLowerCase() === wanted;
}

function formAnswerEmpty(value) {
  if (value === null || value === undefined) return true;
  if (Array.isArray(value)) return value.length === 0;
  if (typeof value === "object") return Object.keys(value).length === 0;
  return !normalize(value);
}

/* Shapes raw page answers to the form's questions: choices must be one of the options, grids become
   { row: column }, files are decoded and returned separately for storage, hidden questions are dropped. */
function normalizeFormAnswers(form, rawAnswers, { keepFiles = {} } = {}) {
  const raw = rawAnswers && typeof rawAnswers === "object" && !Array.isArray(rawAnswers) ? rawAnswers : {};
  const answers = {};
  const files = [];
  const byKey = new Map();
  for (const key of Object.keys(raw)) byKey.set(normalizeSlug(key, ""), raw[key]);
  const pick = (field) => (byKey.has(field.name) ? byKey.get(field.name) : raw[field.name]);
  for (const field of form.fields) {
    const value = pick(field);
    const type = field.type;
    if (type === "checkboxes") {
      const list = (Array.isArray(value) ? value : normalize(value) ? String(value).split(/\s*[,|]\s*/) : []).map((v) => normalize(v).slice(0, 80)).filter(Boolean);
      answers[field.name] = field.options.length ? list.filter((v) => field.options.includes(v)) : list.slice(0, 30);
    } else if (type === "select" || type === "radio") {
      const text = normalize(value).slice(0, 80);
      answers[field.name] = field.options.length ? (field.options.includes(text) ? text : "") : text;
    } else if (type === "grid") {
      const obj = value && typeof value === "object" && !Array.isArray(value) ? value : {};
      const out = {};
      for (const row of field.rows || []) {
        const col = normalize(obj[row] ?? obj[normalizeSlug(row, "")]).slice(0, 80);
        if (col && (!field.options.length || field.options.includes(col))) out[row] = col;
      }
      answers[field.name] = out;
    } else if (type === "scale") {
      const n = Number(value);
      answers[field.name] = Number.isInteger(n) && n >= 1 && n <= (field.max || 5) ? String(n) : "";
    } else if (type === "checkbox") {
      answers[field.name] = value === true || /^(yes|true|on|1)$/i.test(normalize(value)) ? "Yes" : "No";
    } else if (type === "file") {
      if (value && typeof value === "object" && value.fileId && keepFiles[field.name]?.fileId === value.fileId) {
        answers[field.name] = keepFiles[field.name];
      } else if (value && typeof value === "object" && (value.data || value.base64 || value.content)) {
        const parsed = parseUploadedDocument(value, `${field.name}-file`);
        if (parsed?.error) return { error: parsed.error };
        if (parsed?.buffer) {
          if (parsed.buffer.length > MAX_FORM_ANSWER_FILE_BYTES) return { error: `${field.label}: files must be 8MB or smaller.` };
          files.push({ fieldName: field.name, filename: parsed.filename, mime: parsed.mime, buffer: parsed.buffer });
          answers[field.name] = { pending: true, filename: parsed.filename };
        }
      } else if (keepFiles[field.name]) {
        answers[field.name] = keepFiles[field.name];
      }
    } else {
      answers[field.name] = normalize(value).slice(0, type === "textarea" ? 4000 : 500);
    }
  }
  // hidden questions never keep an answer
  for (const field of form.fields) if (!formFieldVisible(field, answers)) delete answers[field.name];
  if (files.length > MAX_FORM_ANSWER_FILES) return { error: `Up to ${MAX_FORM_ANSWER_FILES} files per submission.` };
  const missing = form.fields.filter((field) => field.required && formFieldVisible(field, answers)).filter((field) => formAnswerEmpty(answers[field.name])).map((field) => field.label);
  return { answers, files: files.filter((file) => !formFieldVisible(form.fields.find((f) => f.name === file.fieldName), answers) ? false : true), missing };
}

async function storeFormAnswerFiles(submissionId, answers, files) {
  if (!files.length) return answers;
  const next = { ...answers };
  for (const file of files) {
    const row = await db.one(
      `insert into churpay_form_files (submission_id, field_name, filename, mime, bytes, content) values ($1, $2, $3, $4, $5, $6) returning id`,
      [submissionId, file.fieldName, file.filename, file.mime, file.buffer.length, file.buffer]
    );
    next[file.fieldName] = { fileId: row.id, filename: file.filename, mime: file.mime, bytes: file.buffer.length };
  }
  await db.none(`update churpay_form_submissions set answers = $2::jsonb, updated_at = now() where id = $1`, [submissionId, JSON.stringify(next)]);
  return next;
}

/* Edit-after-submit link: an HMAC of the submission id, valid while the form allows editing. */
function formEditToken(submissionId) {
  const secret = normalize(process.env.JWT_SECRET) || "churpay-dev-insecure-secret-change-me";
  return crypto.createHmac("sha256", secret).update(`form-edit:${submissionId}`).digest("hex").slice(0, 40);
}
function formEditTokenValid(submissionId, token) {
  const expected = formEditToken(submissionId);
  const given = normalize(token);
  return given.length === expected.length && crypto.timingSafeEqual(Buffer.from(given), Buffer.from(expected));
}
function formEditAllowed(form) {
  const allow = form?.settings?.allowEdit;
  if (allow === false || /^(false|0|no|off)$/i.test(String(allow ?? ""))) return false;
  return !(form?.endsAt && new Date(form.endsAt).getTime() < Date.now());
}
function formPublicUrl(form) {
  return form.ownerType === "ORGANIZER"
    ? `${normalizeApiBaseUrl()}/forms/o/${encodeURIComponent(form.owner.organizerSlug || "")}/${encodeURIComponent(form.slug)}`
    : `${normalizeApiBaseUrl()}/forms/${encodeURIComponent(form.owner.joinCode || "")}/${encodeURIComponent(form.slug)}`;
}
function formEditUrl(form, submissionId) {
  return formEditAllowed(form) ? `${formPublicUrl(form)}?edit=${encodeURIComponent(submissionId)}&token=${encodeURIComponent(formEditToken(submissionId))}` : "";
}

function normalizeFormFields(value) {
  const rows = Array.isArray(value) ? value : [];
  return rows
    .map((field) => {
      if (typeof field === "string") {
        const label = normalize(field).slice(0, 80);
        return label ? { name: normalizeSlug(label, "field"), label, type: "text", required: false } : null;
      }
      const label = normalize(field?.label || field?.name).slice(0, 80);
      if (!label) return null;
      const type = normalize(field?.type || "text").toLowerCase();
      const safeType = PUBLIC_FORM_FIELD_TYPES.includes(type) ? type : "text";
      const listOf = (value, max) => (Array.isArray(value) ? value.map((option) => normalize(typeof option === "string" ? option : option?.label || option?.value).slice(0, 80)).filter(Boolean).slice(0, max) : []);
      const options = listOf(field?.options, 30);
      const placeholder = normalize(field?.placeholder).slice(0, 120);
      const help = normalize(field?.help || field?.hint).slice(0, 200);
      const showIfField = normalize(field?.showIf?.field).slice(0, 60);
      const showIfValue = normalize(field?.showIf?.value).slice(0, 80);
      return {
        name: normalizeSlug(field?.name || label, "field"),
        label,
        type: safeType,
        required: parseBool(field?.required, false),
        options,
        ...(safeType === "grid" ? { rows: listOf(field?.rows, 20) } : {}),
        ...(safeType === "scale" ? { max: Number(field?.max) === 10 ? 10 : 5 } : {}),
        ...(placeholder ? { placeholder } : {}),
        ...(help ? { help } : {}),
        ...(showIfField && showIfValue ? { showIf: { field: normalizeSlug(showIfField, "field"), value: showIfValue } } : {}),
      };
    })
    .filter(Boolean)
    .slice(0, 40);
}

function defaultFormFields(kind = "registration") {
  if (kind === "pledge") {
    return [
      { name: "pledgeAmount", label: "Amount pledged", type: "number", required: false, options: [] },
      { name: "serveArea", label: "Where would you like to serve?", type: "text", required: false, options: [] },
      { name: "prayerNotes", label: "Prayer notes", type: "textarea", required: false, options: [] },
    ];
  }
  return [
    { name: "emergencyContact", label: "Emergency contact", type: "text", required: false, options: [] },
    { name: "ticketType", label: "Ticket or fee type", type: "select", required: false, options: ["Full camp", "Student", "Day visit"] },
    { name: "notes", label: "Notes", type: "textarea", required: false, options: [] },
  ];
}

function normalizeFormRow(row) {
  if (!row) return null;
  const fields = normalizeFormFields(row.fields);
  const amount = Number(row.amount || 0);
  const depositPercent = Number(row.depositPercent ?? row.deposit_percent ?? 0);
  return {
    id: row.id,
    ownerType: row.ownerType || row.owner_type,
    slug: row.slug,
    title: row.title,
    description: row.description || "",
    formType: row.formType || row.form_type || "REGISTRATION",
    status: row.status || "PUBLISHED",
    visibility: row.visibility || "PUBLIC",
    currency: normalizeFormCurrency(row.currency),
    amount: Number.isFinite(amount) ? amount : 0,
    depositPercent: Number.isFinite(depositPercent) ? depositPercent : 0,
    paymentMode: row.paymentMode || row.payment_mode || "NONE",
    requirePaymentProof: Boolean(row.requirePaymentProof ?? row.require_payment_proof),
    fields,
    settings: row.settings || {},
    startsAt: row.startsAt || row.starts_at || null,
    endsAt: row.endsAt || row.ends_at || null,
    owner: {
      churchId: row.churchId || row.church_id || null,
      churchName: row.churchName || row.church_name || "",
      churchLogoUrl: row.churchLogoUrl || row.church_logo_url || "",
      joinCode: row.joinCode || row.join_code || "",
      organizerId: row.organizerId || row.organizer_id || null,
      organizerName: row.organizerName || row.organizer_name || "",
      organizerSlug: row.organizerSlug || row.organizer_slug || "",
      organizerStatus: row.organizerStatus || row.organizer_status || "",
      country: row.country || "South Africa",
      city: row.city || "",
    },
  };
}

function formAmountDue(form) {
  const amount = toCurrencyNumber(form?.amount || 0);
  if (!amount) return null;
  const depositPercent = Number(form?.depositPercent || 0);
  const mode = normalize(form?.paymentMode || "").toUpperCase();
  if ((mode === "DEPOSIT" || depositPercent > 0) && depositPercent > 0 && depositPercent < 100) {
    return toCurrencyNumber((amount * depositPercent) / 100);
  }
  return amount;
}

function formPaymentRequired(form) {
  return Number(formAmountDue(form) || 0) > 0 && normalize(form?.paymentMode || "").toUpperCase() !== "NONE";
}

function formPaymentReviewRequired(form) {
  const mode = normalize(form?.paymentMode || "").toUpperCase();
  return ["POP", "DEPOSIT", "MANUAL"].includes(mode) || Boolean(form?.requirePaymentProof);
}

function formPaystackCheckoutRequired(form) {
  return formPaymentRequired(form) && normalize(form?.paymentMode || "").toUpperCase() === "PAYSTACK";
}

function makeFormReceiptReference() {
  return `FORM-${crypto.randomBytes(5).toString("hex").toUpperCase()}`;
}

async function resolveFormPaymentFund(form) {
  const churchId = normalize(form?.owner?.churchId);
  if (!isUuid(churchId)) return null;
  await ensureRequiredChurchFunds(churchId);

  const settings = form?.settings && typeof form.settings === "object" ? form.settings : {};
  const fundId = normalize(settings.fundId || settings.fund_id);
  const fundCode = normalize(settings.fundCode || settings.fund || settings.fund_code).toLowerCase();
  let fund = null;
  if (isUuid(fundId)) {
    fund = await db.oneOrNone(
      `select id, code, name, coalesce(active, true) as active
       from funds
       where id=$1 and church_id=$2
       limit 1`,
      [fundId, churchId]
    );
  }
  if (!fund && fundCode) {
    fund = await db.oneOrNone(
      `select id, code, name, coalesce(active, true) as active
       from funds
       where church_id=$1 and lower(code)=lower($2)
       limit 1`,
      [churchId, fundCode]
    );
  }
  if (!fund) {
    fund = await db.oneOrNone(
      `select id, code, name, coalesce(active, true) as active
       from funds
       where church_id=$1 and lower(code)='general'
       limit 1`,
      [churchId]
    );
  }
  if (!fund) {
    fund = await db.oneOrNone(
      `select id, code, name, coalesce(active, true) as active
       from funds
       where church_id=$1 and coalesce(active, true)=true
       order by name asc
       limit 1`,
      [churchId]
    );
  }
  return fund?.active ? fund : null;
}

function builtInOrganizerForm(organizerSlug, formSlug) {
  const owner = normalizeSlug(organizerSlug, "organizer");
  const slug = normalizeSlug(formSlug, "form");
  if (owner !== "raising-giant-eagles" || slug !== "prophetic-camp-2026") return null;
  return {
    ownerSlug: "raising-giant-eagles",
    ownerName: "Raising Giant Eagles",
    title: "Prophetic Camp 2026",
    slug: "prophetic-camp-2026",
    description:
      "Registration for Prophetic Camp 2026 at Camp Zenith, Heidelberg, Gauteng. Deposit and proof of payment can be captured here for Churpay review.",
    formType: "REGISTRATION",
    paymentMode: "POP",
    amount: 650,
    depositPercent: 50,
    requirePaymentProof: true,
    fields: [
      { name: "studentStatus", label: "Student status", type: "select", required: true, options: ["Standard", "Undergraduate student", "Day visitor"] },
      { name: "attendance", label: "Attendance option", type: "select", required: true, options: ["Full camp", "Day visit"] },
      { name: "emergencyContact", label: "Emergency contact", type: "text", required: false, options: [] },
      { name: "notes", label: "Notes", type: "textarea", required: false, options: [] },
    ],
  };
}

async function ensureBuiltInOrganizerForm(organizerSlug, formSlug) {
  const builtIn = builtInOrganizerForm(organizerSlug, formSlug);
  if (!builtIn) return null;
  const organizer = await db.one(
    `
    insert into churpay_form_organizers (
      slug, name, organization_type, contact_name, contact_phone, country, city, status, metadata
    ) values (
      $1,$2,'MINISTRY',$2,'','South Africa','Heidelberg','REQUESTED',$3::jsonb
    )
    on conflict (slug) do update set
      name = excluded.name,
      updated_at = now()
    returning id, slug, name, status, country, city
    `,
    [builtIn.ownerSlug, builtIn.ownerName, JSON.stringify({ source: "built_in_event_example" })]
  );
  return db.one(
    `
    insert into churpay_forms (
      organizer_id, owner_type, slug, title, description, form_type, status, visibility,
      currency, amount, deposit_percent, payment_mode, require_payment_proof, fields, settings
    ) values (
      $1,'ORGANIZER',$2,$3,$4,$5,'PUBLISHED','PUBLIC','ZAR',$6,$7,$8,$9,$10::jsonb,$11::jsonb
    )
    on conflict (organizer_id, slug) where organizer_id is not null do update set
      title = excluded.title,
      description = excluded.description,
      status = 'PUBLISHED',
      visibility = 'PUBLIC',
      amount = excluded.amount,
      deposit_percent = excluded.deposit_percent,
      payment_mode = excluded.payment_mode,
      require_payment_proof = excluded.require_payment_proof,
      fields = excluded.fields,
      updated_at = now()
    returning
      churpay_forms.*,
      $12::text as "organizerName",
      $13::text as "organizerSlug",
      $14::text as "organizerStatus",
      $15::text as country,
      $16::text as city
    `,
    [
      organizer.id,
      builtIn.slug,
      builtIn.title,
      builtIn.description,
      builtIn.formType,
      builtIn.amount,
      builtIn.depositPercent,
      builtIn.paymentMode,
      builtIn.requirePaymentProof,
      JSON.stringify(builtIn.fields),
      JSON.stringify({ venue: "Camp Zenith, Heidelberg, Gauteng", eventDates: "28-30 Aug 2026" }),
      organizer.name,
      organizer.slug,
      organizer.status,
      organizer.country,
      organizer.city,
    ]
  );
}

async function ensureBuiltInChurchForm(joinCode, formSlug) {
  const safeJoinCode = normalize(joinCode).toUpperCase();
  const slug = normalizeSlug(formSlug, "form");
  const church = await db.oneOrNone(
    `select id, name, join_code as "joinCode" from churches where upper(join_code)=upper($1) and coalesce(active, true)=true limit 1`,
    [safeJoinCode]
  );
  if (!church) return null;
  let template = null;
  if (slug === "youth-camp-registration" || slug === "church-camp-registration") {
    template = {
      slug,
      title: "Youth camp registration",
      description: "Capture camp attendance, contact details, consent notes, and payment proof in one Churpay form.",
      formType: "REGISTRATION",
      paymentMode: "POP",
      amount: 650,
      depositPercent: 50,
      requirePaymentProof: true,
      fields: defaultFormFields("registration"),
    };
  }
  if (slug === "church-plant-volunteer-pledge" || slug === "church-project-pledge") {
    template = {
      slug,
      title: "Church plant volunteer and pledge",
      description: "Capture pledges, volunteer interest, and prayer notes for a church project.",
      formType: "PLEDGE",
      paymentMode: "NONE",
      amount: 0,
      depositPercent: 0,
      requirePaymentProof: false,
      fields: defaultFormFields("pledge"),
    };
  }
  if (!template) return null;
  return db.one(
    `
    insert into churpay_forms (
      church_id, owner_type, slug, title, description, form_type, status, visibility,
      currency, amount, deposit_percent, payment_mode, require_payment_proof, fields, settings
    ) values (
      $1,'CHURCH',$2,$3,$4,$5,'PUBLISHED','PUBLIC','ZAR',$6,$7,$8,$9,$10::jsonb,$11::jsonb
    )
    on conflict (church_id, slug) where church_id is not null do update set
      title = excluded.title,
      description = excluded.description,
      status = 'PUBLISHED',
      visibility = 'PUBLIC',
      fields = excluded.fields,
      updated_at = now()
    returning
      churpay_forms.*,
      $12::text as "churchName",
      $13::text as "joinCode"
    `,
    [
      church.id,
      template.slug,
      template.title,
      template.description,
      template.formType,
      template.amount,
      template.depositPercent,
      template.paymentMode,
      template.requirePaymentProof,
      JSON.stringify(template.fields),
      JSON.stringify({ source: "built_in_church_form" }),
      church.name,
      church.joinCode,
    ]
  );
}

function decodeBase64Strict(value, errorMessage) {
  const base64 = normalize(value).replace(/\s+/g, "");
  if (!base64) return { buffer: null };
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(base64) || base64.length % 4 === 1) {
    return { error: errorMessage };
  }
  const firstPad = base64.indexOf("=");
  if (firstPad !== -1 && !/^=+$/.test(base64.slice(firstPad))) {
    return { error: errorMessage };
  }

  const buffer = Buffer.from(base64, "base64");
  if (!buffer?.length) return { buffer: null };
  if (buffer.toString("base64").replace(/=+$/, "") !== base64.replace(/=+$/, "")) {
    return { error: errorMessage };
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
    const match = base64.match(/^data:([^;]+);base64,(.+)$/i);
    if (match) {
      mime = mime || normalize(match[1]).toLowerCase();
      base64 = normalize(match[2]);
    }
  }

  if (!base64) return null;

  const decoded = decodeBase64Strict(base64, "Invalid document encoding");
  if (decoded.error) return { error: decoded.error };
  const buffer = decoded.buffer;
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

  const decoded = decodeBase64Strict(base64, "Invalid CV encoding");
  if (decoded.error) return { error: decoded.error };
  const buffer = decoded.buffer;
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
  const platformFee = readPlatformFeeConfig();
  const superPct = Number(process.env.SUPERADMIN_CUT_PCT ?? DEFAULT_SUPERADMIN_CUT_PCT);
  return {
    ...platformFee,
    superPct: Number.isFinite(superPct) ? superPct : DEFAULT_SUPERADMIN_CUT_PCT,
  };
}

async function readFeeConfigForChurch(churchId) {
  const platformFee = await resolveChurchPlatformFeeConfig(db, churchId);
  const superPct = Number(process.env.SUPERADMIN_CUT_PCT ?? DEFAULT_SUPERADMIN_CUT_PCT);
  return {
    ...platformFee,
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

// "Cover the card fee" (founder 2026-10-27): the member adds Paystack's fee to the gift so the church receives the
// whole amount they meant to give (src/card-fee-cover.js). The cover is part of the gift.
async function cardFeeCoverForChurch(amount, churchId) {
  const cfg = churchId ? await readFeeConfigForChurch(churchId) : readFeeConfig();
  return cardFeeCoverFor(amount, (a) => platformFeeFor(a, cfg));
}

async function buildFeeBreakdown(amountRaw, churchId = null) {
  const amount = toCurrencyNumber(amountRaw);
  const cfg = churchId ? await readFeeConfigForChurch(churchId) : readFeeConfig();
  const platformFeeAmount = toCurrencyNumber(platformFeeFor(amount, cfg));
  const amountGross = toCurrencyNumber(amount + platformFeeAmount);
  const superadminCutAmount = toCurrencyNumber(platformFeeAmount * cfg.superPct);
  return {
    amount,
    platformFeeAmount,
    platformFeePct: cfg.pct,
    platformFeeFixed: platformFeeFixedFor(amount, cfg),
    platformFeeCap: PLATFORM_FEE_CAP,
    platformFeeTierCode: cfg.tierCode || null,
    platformFeeTierLabel: cfg.tierLabel || null,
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

function getPaymentCallbackUrls(paymentIntentId, mPaymentId = null, provider = "paystack") {
  const baseUrl = normalizeApiBaseUrl();
  const providerKey = "paystack";
  let returnUrl = `${baseUrl}/api/${providerKey}/return`;
  let cancelUrl = `${baseUrl}/api/${providerKey}/cancel`;
  const notifyUrl = `${baseUrl}/webhooks/paystack`;

  returnUrl = appendQueryParam(returnUrl, "pi", paymentIntentId);
  cancelUrl = appendQueryParam(cancelUrl, "pi", paymentIntentId);
  returnUrl = appendQueryParam(returnUrl, "mp", mPaymentId);
  cancelUrl = appendQueryParam(cancelUrl, "mp", mPaymentId);

  return { returnUrl, cancelUrl, notifyUrl };
}

function getPayfastCallbackUrls(paymentIntentId, mPaymentId = null) {
  return getPaymentCallbackUrls(paymentIntentId, mPaymentId, "paystack");
}

function isCheckoutProviderUnavailableError(err) {
  const code = normalize(err?.code).toUpperCase();
  return [
    "PAYMENT_PROVIDER_DISABLED",
    "PAYMENT_PROVIDER_UNSUPPORTED",
    "PAYMENT_PROVIDER_NOT_IMPLEMENTED",
    "PAYMENT_PROVIDER_UNAVAILABLE",
    "PAYSTACK_NOT_CONNECTED",
    "PAYSTACK_SECRET_KEY_MISSING",
    "PAYSTACK_EMAIL_REQUIRED",
  ].includes(code);
}

async function createCheckoutWithGateway(churchId, payload) {
  const gateway = await PaymentGatewayFactory.get(churchId);
  const result = await gateway.createIntent({ churchId, ...payload });
  return {
    ...result,
    provider: String(result?.provider || gateway?.provider || DEFAULT_PAYMENT_PROVIDER).trim().toLowerCase() || DEFAULT_PAYMENT_PROVIDER,
  };
}

function makeMpaymentId() {
  return "CP-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

function makeCashReference() {
  return "CASH-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

const CHURCH_PAUSED_GIVING_ERROR =
  "Church paused. Payments and giving records are disabled while Churpay completes review.";

async function ensureChurchAcceptsGiving(churchId, res) {
  const normalizedChurchId = String(churchId || "").trim();
  if (!normalizedChurchId) {
    if (res) res.status(400).json({ error: "Church not found" });
    return false;
  }
  const church = await db.oneOrNone(
    "select id, coalesce(active, true) as active from churches where id=$1 limit 1",
    [normalizedChurchId]
  );
  if (!church?.id) {
    if (res) res.status(404).json({ error: "Church not found" });
    return false;
  }
  if (church.active === false) {
    if (res) {
      res.status(423).json({
        error: CHURCH_PAUSED_GIVING_ERROR,
        code: "CHURCH_PAUSED",
      });
    }
    return false;
  }
  return true;
}

async function resolvePublicGivingChurchByJoinCode(joinCode) {
  const code = normalize(joinCode).toUpperCase();
  if (!code) return null;
  return db.oneOrNone(
    `select id, name, join_code as "joinCode"
     from churches
     where upper(join_code)=upper($1)`,
    [code]
  );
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

function currentOrNextSundayIsoDate() {
  // For service/cash records, Sunday should mean today's service, not next week's.
  const now = new Date();
  const day = now.getUTCDay(); // 0=Sun..6=Sat
  const daysUntilSunday = (7 - day) % 7;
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
    subject: "Verify your Churpay onboarding admin email",
    recipientName: adminFullName || "there",
    headline: "Verify Admin Email",
    intro: `You started onboarding for ${churchName || "your church"}.`,
    code: challenge.code,
    codeLabel: "Email verification code",
    expiresAt: challenge.expiresAt.toISOString(),
    statusPill: "EMAIL VERIFICATION",
    details: [["Church", churchName || "Your church"], ["Request ID", String(requestId || "").trim()]],
    notes: [
      "This verifies the admin email for the onboarding request. It is not a sign-in 2FA code.",
      "Use this code once. If you did not request onboarding, ignore this email.",
    ],
    actionLabel: "Verify Email",
    actionUrl: verifyLink,
    webBaseUrl: normalizeWebBaseUrl(),
  });
  const delivery = await sendEmail({ to: adminEmail, ...mail });
  return { delivery, verifyLink };
}

async function sendChurchOnboardingPendingReviewEmail({ requestId }) {
  const hasOnboardingSubscriptionPlan = await hasColumn(
    "church_onboarding_requests",
    "subscription_plan_code"
  ).catch(() => false);
  const hasOnboardingChurchSizeCategory = await hasColumn(
    "church_onboarding_requests",
    "church_size_category"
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
      },
      ${
        hasOnboardingChurchSizeCategory
          ? "church_size_category as \"churchSizeCategory\""
          : `null::text as "churchSizeCategory"`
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
      onboardingChurchSizeCategoryLabel(row?.churchSizeCategory)
        ? ["Church size", onboardingChurchSizeCategoryLabel(row?.churchSizeCategory)]
        : null,
      ["Selected plan", onboardingSubscriptionPlanLabel(row?.subscriptionPlanCode)],
      ["Status", "Pending review"],
    ].filter(Boolean),
    notes: ["You will get an email once your application is approved or rejected."],
    actionLabel: "Track Application",
    actionUrl: trackUrl,
    webBaseUrl: base,
  });

  const delivery = await sendEmail({ to: adminEmail, ...mail });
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
    // and the times when nobody who takes demos is free in the CRM calendar (founder 2026-10-22): a website booking
    // never lands on a rep's demo or visit
    const crmBusy = await busyDemoSlots(db, { days, slots: BOOK_DEMO_TIME_SLOTS }).catch((err) => {
      console.error("[public/book-demo/availability] crm calendar", err?.message || err);
      return [];
    });
    const seenSlots = new Set(unavailableSlots.map((slot) => `${slot.date} ${slot.time}`));
    for (const slot of crmBusy) {
      if (seenSlots.has(`${slot.date} ${slot.time}`)) continue;
      unavailableSlots.push({ date: slot.date, time: slot.time, status: "BOOKED", count: 1 });
    }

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
    // the CRM calendar too: somebody who takes demos must be free then (founder 2026-10-22)
    const crmBusy = existingSlot?.id
      ? []
      : await busyDemoSlots(db, { from: new Date(`${preferredDate}T00:00:00+02:00`), days: 0, slots: [preferredTime], meetingType: meetingType || null }).catch(() => []);
    if (existingSlot?.id || crmBusy.some((slot) => slot.date === preferredDate && slot.time === preferredTime)) {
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
      await sendEmail({ to: email, ...customerEmail });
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
        await sendEmail({ to: recipient, ...adminEmail });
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

// Settings the mobile app reads at start. iosCheckout: how the iPhone app opens Paystack's page.
//   "sheet" (default)  Safari's sheet over the app (SFSafariViewController)
//   "safari"           the Safari app itself, the plain reading of App Store guideline 3.2.2 (iv); the fallback if App
//                      Review objects to the sheet: set IOS_CHECKOUT_PRESENTATION=safari
router.get("/app-settings", (_req, res) => {
  const iosCheckout = String(process.env.IOS_CHECKOUT_PRESENTATION || "").trim().toLowerCase() === "safari" ? "safari" : "sheet";
  res.setHeader("Cache-Control", "public, max-age=60"); // phones keep the answer for this long, so a change lands within a minute
  return res.json({ iosCheckout });
});

// Errors seen in a browser (the portals report their own crashes here). Small, truncated, and capped per address.
const clientErrorHits = new Map();
router.post("/client-errors", (req, res) => {
  try {
    const ip = req.ip || "unknown"; const now = Date.now(); const hit = clientErrorHits.get(ip);
    if (!hit || now - hit.at > 60000) clientErrorHits.set(ip, { at: now, n: 1 }); else if ((hit.n += 1) > 10) return res.status(204).end();
    if (clientErrorHits.size > 5000) clientErrorHits.clear();
    const source = ["admin-portal", "owner-portal", "support-portal", "sales-portal", "give-page", "public-page", "app"].includes(String(req.body?.source)) ? String(req.body.source) : "browser";
    const message = String(req.body?.message || "").slice(0, 500);
    // Not errors: a session that ran out, a phone that lost signal, a request the page cancelled itself.
    const noise = /^Script error\.?$|unauthori[sz]ed|session (has )?expired|failed to fetch|network request failed|networkerror|load failed|aborted|cancell?ed|timed? ?out/i;
    if (message && !noise.test(message)) {
      recordError({ source, tag: `[${source}] ${String(req.body?.kind || "error").slice(0, 40)}`, message, stack: String(req.body?.stack || "").slice(0, 3000), route: String(req.body?.page || "").slice(0, 200) });
    }
    return res.status(204).end();
  } catch {
    return res.status(204).end();
  }
});

// The invoice PDF from an email: the link carries a signed token, so a treasurer can open it without signing in.
router.get("/subscription-invoices/:invoiceId/pdf", async (req, res) => {
  try {
    const invoiceId = String(req.params.invoiceId || "").trim();
    if (!/^[0-9a-f-]{36}$/i.test(invoiceId) || !verifySubscriptionInvoiceToken(req.query.token, invoiceId)) {
      return res.status(401).json({ error: "This invoice link is not valid any more. Open the invoice from the portal under Admin, Subscription." });
    }
    const invoice = await getSubscriptionInvoice(invoiceId);
    if (!invoice || invoice.status === "VOID") return res.status(404).json({ error: "Invoice not found" });
    const pdf = await buildSubscriptionInvoicePdf(invoice);
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader("Cache-Control", "private, no-store");
    res.setHeader("Content-Disposition", `inline; filename="churpay-invoice-${invoice.invoiceNumber}.pdf"`);
    return res.send(pdf);
  } catch (err) {
    console.error("[public/subscription-invoices] pdf error", err?.message || err);
    return res.status(500).json({ error: "Could not open the invoice" });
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
      select id, name, join_code as "joinCode", nullif(trim(coalesce(logo_url, '')), '') as "logoUrl"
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

router.get("/projects", async (req, res) => {
  try {
    const exists = await hasTable("church_projects").catch(() => false);
    const limitRaw = Number(req.query?.limit || 30);
    const offsetRaw = Number(req.query?.offset || 0);
    const limit = Number.isFinite(limitRaw) ? Math.max(1, Math.min(60, Math.floor(limitRaw))) : 30;
    const offset = Number.isFinite(offsetRaw) ? Math.max(0, Math.floor(offsetRaw)) : 0;

    if (!exists) {
      res.set("Cache-Control", "public, max-age=60");
      return res.json({ projects: [], meta: { limit, offset, returned: 0 } });
    }

    const rows = await db.any(
      `
      with dedicated_funds as (
        -- a fund counts toward a project only when it serves that one project, so nothing is claimed twice
        select fund_id
        from church_projects
        where fund_id is not null
        group by fund_id
        having count(*) = 1
      ),
      project_giving as (
        select
          cp.id as project_id,
          coalesce(sum(coalesce(t.amount, 0))::numeric, 0) as raised_amount,
          count(distinct coalesce(
            nullif(lower(trim(coalesce(t.payer_email, pi.payer_email, ''))), ''),
            nullif(regexp_replace(coalesce(t.payer_phone, pi.payer_phone, pi.member_phone, ''), '[^0-9]', '', 'g'), ''),
            nullif(t.reference, ''),
            t.id::text
          ))::int as giver_count
        from church_projects cp
        left join transactions t
          on t.church_id = cp.church_id
         and (
           t.project_id = cp.id
           or (
             -- gifts to the project's own fund count too: givers usually pick the fund, not the project
             t.project_id is null
             and cp.fund_id is not null
             and t.fund_id = cp.fund_id
             and exists (select 1 from dedicated_funds df where df.fund_id = cp.fund_id)
             and t.created_at >= coalesce(cp.starts_at, cp.created_at)
           )
         )
        left join payment_intents pi
          on pi.id = t.payment_intent_id
        where upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
          and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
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
        cp.title,
        cp.slug,
        cp.summary,
        cp.story,
        cp.cover_image_url as "coverImageUrl",
        coalesce(cp.image_urls, '[]'::jsonb) as "imageUrls",
        coalesce(cp.target_amount, 0)::numeric as "targetAmount",
        coalesce(pg.raised_amount, 0)::numeric as "raisedAmount",
        coalesce(pg.giver_count, 0)::int as "giverCount",
        coalesce(nullif(cp.currency, ''), 'ZAR') as currency,
        cp.ends_at as "endsAt",
        cp.created_at as "createdAt",
        c.name as "churchName",
        c.join_code as "joinCode",
        f.id as "fundId",
        f.name as "fundName",
        f.code as "fundCode"
      from church_projects cp
      join churches c
        on c.id = cp.church_id
       and coalesce(c.active, true) = true
       -- the sales demo church is for reps, not the public list next to real churches' projects
       and coalesce(c.is_demo, false) = false
      left join funds f
        on f.id = cp.fund_id
      left join project_giving pg
        on pg.project_id = cp.id
      where upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
        and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
        and (cp.starts_at is null or cp.starts_at <= now())
        and (cp.ends_at is null or cp.ends_at >= now())
      order by cp.approved_at desc nulls last, cp.created_at desc
      limit $1 offset $2
      `,
      [limit, offset]
    );

    const projects = rows.map((row) => {
      const target = Number(row.targetAmount || 0);
      const raised = Number(row.raisedAmount || 0);
      const progress = target > 0 ? Math.max(0, Math.min(100, Math.round((raised / target) * 100))) : null;
      return {
        ...row,
        targetAmount: target,
        raisedAmount: raised,
        progressPercent: progress,
        progressLabel: progress === null ? "Open-ended project" : `${progress}% funded`,
      };
    });

    res.set("Cache-Control", "public, max-age=120");
    return res.json({
      projects,
      meta: { limit, offset, returned: projects.length },
    });
  } catch (err) {
    console.error("[public/projects]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load projects" });
  }
});

router.get(["/fundraising-shop/items", "/project-shop/items"], async (req, res) => {
  try {
    const limitRaw = Number(req.query?.limit || 60);
    const offsetRaw = Number(req.query?.offset || 0);
    const limit = Number.isFinite(limitRaw) ? Math.max(1, Math.min(100, Math.floor(limitRaw))) : 60;
    const offset = Number.isFinite(offsetRaw) ? Math.max(0, Math.floor(offsetRaw)) : 0;
    const hasItems = await hasTable("project_items").catch(() => false);

    if (!hasItems) {
      res.set("Cache-Control", "public, max-age=60");
      return res.json({ items: [], meta: { limit, offset, returned: 0 } });
    }

    const rows = await db.any(
      `
      select
        i.id,
        i.fund_id as "fundId",
        i.name,
        i.description,
        i.photo_url as "photoUrl",
        coalesce(i.photo_urls, '[]'::jsonb) as "photoUrls",
        i.price,
        i.variants,
        i.fulfilment,
        i.collect_note as "collectNote",
        i.impact_note as "impactNote",
        c.name as "churchName",
        c.join_code as "joinCode",
        c.platform_fee_tier as "platformFeeTier",
        f.name as "fundName",
        f.code as "fundCode",
        (select count(*)::int
          from project_orders o
          where o.item_id = i.id
            and o.status not in ('PENDING_PAYMENT', 'CANCELLED', 'REFUNDED')) as "soldCount"
      from project_items i
      join churches c
        on c.id = i.church_id
       and coalesce(c.active, true) = true
      join funds f
        on f.id = i.fund_id
       and f.church_id = i.church_id
       and coalesce(f.active, true) = true
      where i.status = 'ACTIVE'
      order by i.sort_order asc, i.created_at desc
      limit $1 offset $2
      `,
      [limit, offset]
    );

    const items = rows.map((row) => {
      const basePrice = Number(row.price || 0);
      const fee = readPlatformFeeConfigForTier(row.platformFeeTier, process.env, { allowEnvOverride: false });
      const customerPrice = toCurrencyNumber(basePrice + platformFeeFor(basePrice, fee));
      const { platformFeeTier: _platformFeeTier, ...publicRow } = row;
      return {
        ...publicRow,
        price: basePrice,
        customerPrice,
        soldCount: Number(row.soldCount || 0),
      };
    });
    res.set("Cache-Control", "public, max-age=120");
    return res.json({ items, meta: { limit, offset, returned: items.length } });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.json({ items: [], meta: { limit: 60, offset: 0, returned: 0 } });
    }
    console.error("[public/fundraising-shop/items]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load fundraising shop" });
  }
});

router.get("/jobs", async (req, res) => {
  try {
    const search = normalize(req.query?.search);
    const churchId = normalize(req.query?.churchId);
    const scope = normalize(req.query?.scope).toLowerCase();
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

    // the sales demo church's adverts never reach the public jobs board
    if (!churchId) where.push("coalesce(c.is_demo, false) = false");
    if (churchId) {
      where.push(`j.church_id = $${idx}`);
      params.push(churchId);
      idx += 1;
    } else if (scope === "church" || scope === "churches") {
      where.push("j.church_id is not null");
    } else if (["churpay", "company", "platform"].includes(scope)) {
      where.push("j.church_id is null");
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
          ...adminMail,
          text: adminMail.text || notifyLines.join("\n"),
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
      await sendEmail({ to: email, ...applicantMail });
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

router.get("/settlement-banks", async (req, res) => {
  try {
    const banks = await listPaystackBanks({
      country: req.query?.country || "south africa",
      perPage: req.query?.perPage || 100,
    });
    res.set("Cache-Control", "public, max-age=3600");
    return res.json({ ok: true, banks });
  } catch (err) {
    const statusCode = Number(err?.statusCode || 503);
    if (statusCode >= 400 && statusCode < 500) {
      return res.status(statusCode).json({ error: err?.message || "Could not load settlement banks." });
    }
    console.error("[public/settlement-banks] error", err?.message || err, err?.stack);
    return res.status(statusCode).json({ error: err?.message || "Settlement banks are not available." });
  }
});

// The sign-up form checks the bank account with Paystack before the church moves on, so a wrong number or an account in
// a person's name is fixed while they are still on the page (founder 2026-10-03). A few tries per address an hour: each
// one is a Paystack call.
const bankCheckTries = new Map();
router.post("/church-onboarding/bank-check", express.json({ limit: "20kb" }), async (req, res) => {
  try {
    const ip = String(req.ip || req.headers["x-forwarded-for"] || "").split(",")[0].trim() || "unknown";
    const now = Date.now();
    const tries = (bankCheckTries.get(ip) || []).filter((t) => now - t < 60 * 60 * 1000);
    if (tries.length >= 8) return res.status(429).json({ status: "limited", message: "Too many bank checks from here. Carry on: Churpay checks the account again before your church is approved." });
    tries.push(now); bankCheckTries.set(ip, tries);
    if (bankCheckTries.size > 5000) bankCheckTries.clear();

    const churchName = normalize(req.body?.churchName);
    const bankCode = normalizeBranchCode(normalize(req.body?.settlementBranchCode ?? req.body?.branchCode));
    const accountNumber = normalizeAccountNumber(req.body?.settlementAccountNumber ?? req.body?.accountNumber);
    const accountName = normalize(req.body?.settlementAccountName ?? req.body?.accountName);
    const accountType = normalize(req.body?.settlementAccountType ?? req.body?.accountType) || "Current";
    const registrationNumber = normalizeRegistrationNumber(req.body?.registrationNumber);
    const representativeIdNumber = normalizeSaIdNumber(req.body?.representativeIdNumber);
    if (!churchName || !bankCode || !accountNumber || !accountName) return res.status(400).json({ status: "incomplete", message: "Fill in the church name and every bank field first." });
    if (registrationNumber === null) return res.status(400).json({ status: "incomplete", field: "registrationNumber", message: "Type the registration number exactly as it is on the certificate, for example 2019/123456/08 or 123-456 NPO." });
    if (representativeIdNumber === null) return res.status(400).json({ status: "incomplete", field: "representativeIdNumber", message: "That ID number is not a valid South African ID. Check the 13 digits." });
    const documentType = registrationNumber ? "businessRegistrationNumber" : representativeIdNumber ? "identityNumber" : "";
    const documentNumber = registrationNumber || representativeIdNumber || "";
    if (!documentNumber) return res.status(400).json({ status: "incomplete", message: "Add the registration number or the representative's ID number first." });

    const result = await checkChurchBankAccount({ churchName, bankCode, accountNumber, accountName, accountType, documentType, documentNumber });
    if (result.status === "unavailable") return res.json({ status: "unavailable", message: "The bank check is not available right now." });
    const message = result.status === "verified"
      ? "The account is in the church's name."
      : result.status === "name_mismatch"
        ? `${result.error || "This account is not in the church's name."} Gifts must settle to the church's own account.`
        : `Paystack could not check this account: ${result.error || "try again"}. Check the account number, branch code and registration number.`;
    return res.json({ status: result.status, message });
  } catch (err) {
    console.error("[public/church-onboarding/bank-check]", err?.message || err);
    return res.status(500).json({ status: "error", message: "The bank check is not available right now. Carry on: Churpay checks it again before approval." });
  }
});

// A sign-up started together with a Churpay rep (founder 2026-10-25): the one-time code in the link fills in what the
// CRM knows about the church. Only church contact details; never passwords, bank details or documents.
router.get("/church-onboarding/prefill/:token", async (req, res) => {
  try {
    const fields = await openSignupHandoff(db, req.params.token);
    if (!fields) return res.status(404).json({ error: "This sign-up link has expired. Ask your Churpay contact for a new one." });
    res.setHeader("Cache-Control", "no-store");
    return res.json({ fields });
  } catch (err) {
    console.error("[public/church-onboarding/prefill]", err?.message || err);
    return res.status(500).json({ error: "Could not load the sign-up details." });
  }
});

// The email is confirmed inside the form, before the application can be sent (onboarding-email-check.js).
router.post("/church-onboarding/email-code", express.json({ limit: "20kb" }), async (req, res) => {
  try {
    const email = validateEmail(req.body?.email);
    if (!email) return res.status(400).json({ error: "Type a valid email address.", code: "EMAIL_INVALID" });
    const check = await startEmailCheck(db, email);
    const churchName = normalize(req.body?.churchName).slice(0, 160);
    const mail = buildBrandedCodeEmail({
      subject: "Your Churpay sign-up code",
      recipientName: normalize(req.body?.name).slice(0, 80) || "there",
      headline: "Confirm your email",
      intro: `Type this code in the sign-up form${churchName ? ` for ${churchName}` : ""}.`,
      code: check.code,
      codeLabel: "Sign-up code",
      expiresAt: check.expiresAt.toISOString(),
      statusPill: "CHURCH SIGN-UP",
      details: churchName ? [["Church", churchName]] : [],
      notes: ["If you did not start a church sign-up on Churpay, ignore this email."],
      webBaseUrl: normalizeWebBaseUrl(),
    });
    let delivered = true;
    try {
      await sendEmail({ to: check.email, ...mail });
    } catch (err) {
      delivered = false;
      console.error("[public/church-onboarding/email-code] email failed", err?.message || err);
    }
    if (!delivered) return res.status(502).json({ error: "We could not send an email to that address. Check it and try again.", code: "EMAIL_NOT_SENT" });
    return res.json({ ok: true, email: check.email, expiresAt: check.expiresAt.toISOString() });
  } catch (err) {
    if (err?.status) return res.status(err.status).json({ error: err.message, code: err.code });
    console.error("[public/church-onboarding/email-code]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "We could not send the code. Please try again." });
  }
});

router.post("/church-onboarding/email-code/check", express.json({ limit: "20kb" }), async (req, res) => {
  try {
    const email = validateEmail(req.body?.email);
    if (!email) return res.status(400).json({ error: "Type a valid email address.", code: "EMAIL_INVALID" });
    const done = await confirmEmailCheck(db, email, req.body?.code);
    return res.json({ ok: true, email: done.email, proof: done.proof, expiresAt: done.proofExpiresAt.toISOString() });
  } catch (err) {
    if (err?.status) return res.status(err.status).json({ error: err.message, code: err.code });
    console.error("[public/church-onboarding/email-code/check]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "We could not check the code. Please try again." });
  }
});

router.post("/church-onboarding", onboardingJsonParser, async (req, res) => {
  try {
    const churchName = normalize(req.body?.churchName);
    const churchAddressLine1 = normalize(req.body?.churchAddressLine1);
    const churchAddressLine2 = normalize(req.body?.churchAddressLine2);
    const churchCity = normalize(req.body?.churchCity);
    const churchProvince = normalize(req.body?.churchProvince);
    const churchPostalCode = normalize(req.body?.churchPostalCode);
    const churchCountry = normalize(req.body?.churchCountry) || "South Africa";
    const churchContactName = normalize(req.body?.churchContactName);
    const churchContactPhone = normalizePhone(req.body?.churchContactPhone);
    const churchContactEmail = validateEmail(req.body?.churchContactEmail);
    const pastorFullName = normalize(req.body?.pastorFullName);
    const pastorPhone = normalizePhone(req.body?.pastorPhone);
    const pastorEmail = validateEmail(req.body?.pastorEmail);
    let serviceSchedule = [];
    try {
      serviceSchedule = normalizeChurchServiceSchedule(req.body?.serviceSchedule, { requireOne: true });
    } catch (err) {
      return res.status(400).json({ error: err?.message || "Add at least one weekly service time." });
    }
    const requestedJoinCodeRaw = normalizeJoinCode(req.body?.requestedJoinCode);
    const adminFullName = normalize(req.body?.adminFullName);
    const adminPhone = normalizePhone(req.body?.adminPhone);
    const adminEmail = validateEmail(req.body?.adminEmail);
    const adminEmailConfirm = validateEmail(req.body?.adminEmailConfirm || req.body?.adminEmailConfirmation || req.body?.confirmAdminEmail);
    const adminPassword = typeof req.body?.adminPassword === "string" ? req.body.adminPassword : "";
    const adminPasswordConfirm = typeof req.body?.adminPasswordConfirm === "string" ? req.body.adminPasswordConfirm : "";
    let subscriptionPlanCode = normalizeOnboardingSubscriptionPlanCode(
      req.body?.subscriptionPlanCode || req.body?.planCode || req.body?.growthPlanCode
    );
    const churchSizeCategory = normalizeOnboardingChurchSizeCategory(
      req.body?.churchSizeCategory || req.body?.churchMemberCategory || req.body?.memberCountCategory
    );
    subscriptionPlanCode = onboardingSubscriptionPlanForChurchSize(churchSizeCategory, subscriptionPlanCode);
    const paymentProvider = normalize(req.body?.paymentProvider).toLowerCase();
    const isPaystackOnboarding = paymentProvider === "paystack";
    // PayFast is retired. Keep legacy DB columns nullable/empty while all new onboarding uses Paystack.
    const payfastConnectRequested = false;
    const payfastMerchantId = "";
    const payfastMerchantKey = "";
    const payfastPassphrase = "";
    // Church Life only (founder 2026-11-23): the church signs up to use Church Life, with no bank account. Nothing
    // about payments is asked or checked; giving is switched on later from the portal's Finance tab.
    const churchLifeOnly = parseBool(req.body?.churchLifeOnly ?? req.body?.lifeOnly, false) === true;
    const paystackConnectRequested = churchLifeOnly
      ? false
      : parseBool(req.body?.paystackConnectRequested ?? req.body?.connectPaystack ?? req.body?.activatePayments, false);
    const settlementBankName = normalize(
      req.body?.settlementBankName ?? req.body?.paystackSettlementBank ?? req.body?.bankName
    );
    const settlementAccountName = normalize(
      req.body?.settlementAccountName ?? req.body?.paystackAccountName ?? req.body?.accountName
    );
    const settlementAccountNumber = normalizeAccountNumber(
      req.body?.settlementAccountNumber ?? req.body?.paystackAccountNumber ?? req.body?.accountNumber
    );
    const settlementBranchCodeRaw = normalize(
      req.body?.settlementBranchCode ?? req.body?.paystackBranchCode ?? req.body?.branchCode
    );
    const settlementBranchCode = normalizeBranchCode(settlementBranchCodeRaw);
    const settlementAccountType = normalize(
      req.body?.settlementAccountType ?? req.body?.paystackAccountType ?? req.body?.accountType
    ) || "Current";
    const termsAccepted = parseBool(
      req.body?.acceptTerms ?? req.body?.termsAccepted ?? req.body?.acceptedTerms,
      false
    );
    const cookiesAccepted = parseBool(
      req.body?.acceptCookies ?? req.body?.cookiesAccepted ?? req.body?.acceptedCookies ?? req.body?.cookieConsent,
      false
    );
    const bankProofFreshnessConfirmed = parseBool(
      req.body?.bankProofFreshnessConfirmed ?? req.body?.bankProofRecentConfirmed ?? req.body?.bankProofIsRecent,
      false
    );

    // the numbers on the registration certificate and the representative's ID: Paystack checks the bank account against
    // one of them. Optional for older forms still open in someone's browser; the site asks for both.
    const registrationNumber = normalizeRegistrationNumber(req.body?.registrationNumber ?? req.body?.cipcNumber ?? req.body?.npoNumber);
    if (registrationNumber === null) return res.status(400).json({ error: "Type the registration number exactly as it is on the CIPC or NPO certificate, for example 2019/123456/08 or 123-456 NPO.", field: "registrationNumber" });
    const representativeIdNumber = normalizeSaIdNumber(req.body?.representativeIdNumber ?? req.body?.idNumber);
    if (representativeIdNumber === null) return res.status(400).json({ error: "That ID number is not a valid South African ID. Check the 13 digits.", field: "representativeIdNumber" });

    const cipcDocument = parseUploadedDocument(req.body?.cipcDocument, "cipc-document");
    const bankProofDocument = parseUploadedDocument(
      req.body?.bankProofDocument ?? req.body?.bankConfirmationDocument,
      "bank-proof-document"
    );
    const representativeIdDocument = parseUploadedDocument(
      req.body?.representativeIdDocument ?? req.body?.adminIdDocument ?? req.body?.idDocument,
      "representative-id-document"
    );
    const proofOfAddressDocument = parseUploadedDocument(
      req.body?.proofOfAddressDocument ?? req.body?.addressProofDocument ?? req.body?.proofOfResidenceDocument,
      "proof-of-address-document"
    );
    const representativeAuthorityRaw = normalize(
      req.body?.representativeAuthorityType ?? req.body?.representativeAuthority
    ).toLowerCase();
    const representativeAuthorityType =
      representativeAuthorityRaw === "authorized_by_resolution"
        ? "authorized_by_resolution"
        : representativeAuthorityRaw === "listed_on_registration"
          ? "listed_on_registration"
          : "";
    const representativeAuthorityConfirmed = parseBool(
      req.body?.representativeAuthorityConfirmed ?? req.body?.representativeAuthorityAccepted,
      false
    );
    const representativeAuthorizationDocument = parseUploadedDocument(
      req.body?.representativeAuthorizationDocument ??
        req.body?.authorizationDocument ??
        req.body?.churchResolutionDocument,
      "representative-authorization-document"
    );
    const churchLogoDocument = parseUploadedDocument(
      req.body?.churchLogoDocument ?? req.body?.churchLogo,
      "church-logo"
    );
    const launchFunds = normalizeLaunchFunds(req.body?.launchFunds ?? req.body?.firstFunds);
    let onboardingLook;
    try {
      onboardingLook = cleanOnboardingLook(req.body);
    } catch (err) {
      return res.status(400).json({ error: `Cover photo error: ${err.message}` });
    }

    if (!churchName || !adminFullName || !adminPhone || !adminEmail) {
      return res.status(400).json({ error: "churchName, adminFullName, adminPhone, and adminEmail are required" });
    }
    if (
      !churchAddressLine1 ||
      !churchCity ||
      !churchProvince ||
      !churchCountry ||
      !churchContactName ||
      !churchContactPhone ||
      !churchContactEmail ||
      !pastorFullName ||
      !pastorPhone ||
      !pastorEmail
    ) {
      return res.status(400).json({
        error: "church address, church contact details, and pastor details are required",
      });
    }
    if (!adminEmailConfirm) {
      return res.status(400).json({ error: "adminEmailConfirm is required" });
    }
    if (!churchSizeCategory) {
      return res.status(400).json({ error: "churchSizeCategory is required" });
    }
    if (adminEmail !== adminEmailConfirm) {
      return res.status(400).json({ error: "Admin email confirmation does not match" });
    }
    // The portal login belongs to the church (founder 2026-10-14: 'yes make sign up ask for church email'): its email is
    // the church's own address, never someone's personal account and never the pastor's own email.
    if (pastorEmail && adminEmail === pastorEmail) {
      return res.status(400).json({
        error: "Use the church's own email for the admin login, like admin@ or office@ your church, not the pastor's own email.",
        code: "CHURCH_EMAIL_REQUIRED",
      });
    }
    const emailTaken = await db.oneOrNone("select 1 from members where lower(email) = $1 limit 1", [adminEmail]).catch(() => null);
    if (emailTaken) {
      return res.status(409).json({
        error: "That email already belongs to a Churpay account, maybe someone's own. Use an address only the church uses, like admin@ or office@ your church.",
        code: "CHURCH_EMAIL_TAKEN",
      });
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

    const hasOnboardingPasswordHash = await hasColumn("church_onboarding_requests", "admin_password_hash");
    const hasOnboardingPayfastActivation = await hasColumn(
      "church_onboarding_requests",
      "payfast_connect_requested"
    ).catch(() => false);
    const hasOnboardingSubscriptionPlan = await hasColumn(
      "church_onboarding_requests",
      "subscription_plan_code"
    ).catch(() => false);
    const hasOnboardingChurchSizeCategory = await hasColumn(
      "church_onboarding_requests",
      "church_size_category"
    ).catch(() => false);
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts").catch(() => false);
    const hasOnboardingLogo = await hasColumn("church_onboarding_requests", "church_logo_document").catch(() => false);
    const hasOnboardingLook = await hasColumn("church_onboarding_requests", "church_cover_data_url").catch(() => false);
    const hasOnboardingCoverFocus = await hasColumn("church_onboarding_requests", "church_cover_focus_x").catch(() => false);
    const hasOnboardingLaunchFunds = await hasColumn("church_onboarding_requests", "launch_funds").catch(() => false);
    const hasOnboardingChurchLifeOnly = await hasColumn("church_onboarding_requests", "church_life_only").catch(() => false);
    const hasOnboardingServiceSchedule = await hasColumn(
      "church_onboarding_requests",
      "service_schedule"
    ).catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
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
    if (!hasOnboardingPasswordHash) {
      return res.status(503).json({ error: "Onboarding upgrade in progress. Please retry in a minute." });
    }
    if (!(await supportsOnboardingEmailVerification())) {
      return res.status(503).json({ error: "Onboarding verification upgrade in progress. Please retry shortly." });
    }
    if (!hasOnboardingChurchSizeCategory) {
      return res.status(503).json({ error: "Onboarding church size upgrade in progress. Please retry shortly." });
    }
    if (!hasOnboardingProfileDetails) {
      return res.status(503).json({ error: "Onboarding profile details upgrade in progress. Please retry shortly." });
    }
    if (!hasOnboardingServiceSchedule) {
      return res.status(503).json({ error: "Onboarding service schedule upgrade in progress. Please retry shortly." });
    }
    if (!hasOnboardingComplianceDocuments) {
      return res.status(503).json({ error: "Onboarding compliance document upgrade in progress. Please retry shortly." });
    }
    if (!hasRepresentativeAuthorityFields) {
      return res.status(503).json({ error: "Onboarding representative authority upgrade in progress. Please retry shortly." });
    }
    if (!(await hasTable("legal_documents"))) {
      return res.status(503).json({ error: "Terms upgrade in progress. Please retry shortly." });
    }
    if (payfastConnectRequested && !hasOnboardingPayfastActivation) {
      return res.status(503).json({ error: "Payments activation upgrade in progress. Please retry shortly." });
    }
    if (paystackConnectRequested && !hasOnboardingBankAccounts) {
      return res.status(503).json({ error: "Settlement bank account upgrade in progress. Please retry shortly." });
    }

    if (!cipcDocument) {
      return res.status(400).json({ error: "CIPC document is required" });
    }
    if (!representativeIdDocument) {
      return res.status(400).json({ error: "Primary representative ID document is required" });
    }
    if (!proofOfAddressDocument) {
      return res.status(400).json({ error: "Proof of address is required" });
    }
    if (!representativeAuthorityType) {
      return res.status(400).json({
        error: "Representative authority must be listed_on_registration or authorized_by_resolution",
      });
    }
    if (!representativeAuthorityConfirmed) {
      return res.status(400).json({
        error: "Confirm the representative is listed on official documents or authorized by church resolution.",
      });
    }
    if (representativeAuthorityType === "authorized_by_resolution" && !representativeAuthorizationDocument) {
      return res.status(400).json({
        error: "Representative authorization letter or church resolution is required",
      });
    }
    if (cipcDocument?.error) {
      return res.status(400).json({ error: `CIPC document error: ${cipcDocument.error}` });
    }
    if (bankProofDocument?.error) {
      return res.status(400).json({ error: `Proof of bank account error: ${bankProofDocument.error}` });
    }
    if (representativeIdDocument?.error) {
      return res.status(400).json({ error: `Primary representative ID document error: ${representativeIdDocument.error}` });
    }
    if (proofOfAddressDocument?.error) {
      return res.status(400).json({ error: `Proof of address error: ${proofOfAddressDocument.error}` });
    }
    if (representativeAuthorizationDocument?.error) {
      return res.status(400).json({
        error: `Representative authorization document error: ${representativeAuthorizationDocument.error}`,
      });
    }
    if (churchLogoDocument?.error) {
      return res.status(400).json({ error: `Church logo error: ${churchLogoDocument.error}` });
    }
    if (payfastConnectRequested && (!payfastMerchantId || !payfastMerchantKey)) {
      return res.status(400).json({ error: "payfastMerchantId and payfastMerchantKey are required when Activate Payments is enabled" });
    }
    if (paystackConnectRequested && (!settlementBankName || !settlementAccountName || !settlementAccountNumber)) {
      return res.status(400).json({
        error: "settlementBankName, settlementAccountName, and settlementAccountNumber are required for direct settlement setup",
      });
    }
    if (paystackConnectRequested && !bankProofDocument) {
      return res.status(400).json({
        error: "Proof of bank account in the church name (not older than 3 months) is required for direct settlement setup",
      });
    }
    if (paystackConnectRequested && !bankProofFreshnessConfirmed) {
      return res.status(400).json({
        error: "Confirm the proof of bank account is in the church name and not older than 3 months.",
      });
    }
    if (paystackConnectRequested && settlementBranchCodeRaw && !settlementBranchCode) {
      return res.status(400).json({ error: "settlementBranchCode must be 4 to 10 digits" });
    }
    if (paystackConnectRequested) {
      const settlementNameCheck = validateChurchSettlementAccountName({
        churchName,
        accountName: settlementAccountName,
      });
      if (!settlementNameCheck.ok) {
        return res.status(409).json({
          error:
            settlementNameCheck.reason ||
            "Settlement account holder must clearly match the church or ministry name before payments can be requested.",
          code: settlementNameCheck.code || "SETTLEMENT_ACCOUNT_NAME_MISMATCH",
          details: {
            churchName: settlementNameCheck.churchName || churchName || null,
            accountName: settlementNameCheck.accountName || settlementAccountName || null,
          },
        });
      }
    }
    if (payfastConnectRequested && !hasSecretEncryptionKey()) {
      return res.status(503).json({
        error: "Payments activation is temporarily unavailable. Please contact support.",
      });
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
    // A church must confirm its email in the form first (the owner adding a church for someone is the exception: the
    // church then gets the code by email, as before).
    const emailConfirmed = await hasEmailProof(db, adminEmail, req.body?.emailProof);
    // A sign-up page opened before 2026-11-20 does not know the code step and sends no emailProof at all: it keeps the
    // old way (code by email afterwards) so nobody half-way through a form loses it. Every page loaded since sends the
    // field, and is refused without a confirmed email.
    const pageKnowsCodeStep = typeof req.body?.emailProof !== "undefined";
    if (!emailConfirmed && pageKnowsCodeStep && !superEmailFromRequest(req)) {
      return res.status(400).json({ error: "Confirm your email with the code we sent before sending the application.", code: "EMAIL_NOT_CONFIRMED" });
    }
    const adminPasswordHash = await bcrypt.hash(adminPassword, 10);
    const challenge = createVerificationChallenge();
    // Legacy onboarding schema keeps these columns as NOT NULL, so use the real bank proof
    // when provided and fall back to CIPC only for old/non-settlement submissions.
    const persistedBankConfirmationDocument = bankProofDocument
      ? {
          buffer: bankProofDocument.buffer,
          filename: bankProofDocument.filename,
          mime: bankProofDocument.mime,
        }
      : {
          buffer: cipcDocument.buffer,
          filename: cipcDocument.filename,
          mime: cipcDocument.mime,
        };
    const encryptedPayfastMerchantKey = "";
    const encryptedPayfastPassphrase = "";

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

      // churpay.com/onboarding?rep=<code>: which sales rep's link the applicant came through. Growth › CRM reads it.
      const salesRepCode = String(req.body?.salesRepCode || "").trim().toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 40);
      if (salesRepCode && (await hasColumn("church_onboarding_requests", "sales_rep_code").catch(() => false))) {
        await t.none(`update church_onboarding_requests set sales_rep_code = $2 where id = $1`, [inserted.id, salesRepCode]);
      }
      // Churches › Add a church in the owner portal sends this same sign-up with the owner's sign-in: Onboarding shows
      // "Added by Churpay" (founder 2026-11-11). Nothing else about the application changes.
      const addedBy = superEmailFromRequest(req);
      if (addedBy && (await hasColumn("church_onboarding_requests", "added_by").catch(() => false))) {
        await t.none(`update church_onboarding_requests set added_by = $2 where id = $1`, [inserted.id, addedBy]);
      }
      // the code of a sign-up started together in the CRM: the CRM ties this application to that church's lead
      const salesSignupRef = String(req.body?.salesSignupRef || "").trim();
      if (/^[A-Za-z0-9_-]{16,40}$/.test(salesSignupRef) && (await hasColumn("church_onboarding_requests", "sales_signup_ref").catch(() => false))) {
        await t.none(`update church_onboarding_requests set sales_signup_ref = $2 where id = $1`, [inserted.id, salesSignupRef]);
      }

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

      await t.none(
        `
        update church_onboarding_requests
        set
          church_address_line1 = $2,
          church_address_line2 = nullif($3, ''),
          church_city = $4,
          church_province = $5,
          church_postal_code = nullif($6, ''),
          church_country = $7,
          church_contact_name = $8,
          church_contact_phone = $9,
          church_contact_email = $10,
          pastor_full_name = $11,
          pastor_phone = $12,
          pastor_email = $13,
          updated_at = now()
        where id = $1
        `,
        [
          inserted.id,
          churchAddressLine1,
          churchAddressLine2,
          churchCity,
          churchProvince,
          churchPostalCode,
          churchCountry,
          churchContactName,
          churchContactPhone,
          churchContactEmail,
          pastorFullName,
          pastorPhone,
          pastorEmail,
        ]
      );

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

      if (hasOnboardingChurchSizeCategory) {
        await t.none(
          `
          update church_onboarding_requests
          set
            church_size_category = $2,
            updated_at = now()
          where id = $1
          `,
          [inserted.id, churchSizeCategory]
        );
      }

      if (paystackConnectRequested && hasOnboardingBankAccounts) {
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
            created_at,
            updated_at
          ) values (
            $1, $2, $3, $4, nullif($5, ''), nullif($6, ''), true, now(), now()
          )
          `,
          [
            inserted.id,
            settlementBankName,
            settlementAccountName,
            settlementAccountNumber,
            settlementBranchCode,
            settlementAccountType,
          ]
        );
      }

      if (hasOnboardingLogo && churchLogoDocument) {
        await t.none(
          `
          update church_onboarding_requests
          set
            church_logo_document = $2,
            church_logo_filename = $3,
            church_logo_mime = $4,
            updated_at = now()
          where id = $1
          `,
          [inserted.id, churchLogoDocument.buffer, churchLogoDocument.filename, churchLogoDocument.mime]
        );
      }

      if (hasOnboardingLook && (onboardingLook.cover || onboardingLook.welcome)) {
        await t.none(
          hasOnboardingCoverFocus
            ? "update church_onboarding_requests set church_cover_data_url = $2, welcome_line = $3, church_cover_focus_x = $4, church_cover_focus_y = $5, updated_at = now() where id = $1"
            : "update church_onboarding_requests set church_cover_data_url = $2, welcome_line = $3, updated_at = now() where id = $1",
          hasOnboardingCoverFocus
            ? [inserted.id, onboardingLook.cover, onboardingLook.welcome, onboardingLook.focus?.x ?? null, onboardingLook.focus?.y ?? null]
            : [inserted.id, onboardingLook.cover, onboardingLook.welcome]
        );
      }

      if (hasOnboardingComplianceDocuments) {
        await t.none(
          `
          update church_onboarding_requests
          set
            representative_id_document = $2,
            representative_id_filename = $3,
            representative_id_mime = $4,
            proof_of_address_document = $5,
            proof_of_address_filename = $6,
            proof_of_address_mime = $7,
            updated_at = now()
          where id = $1
          `,
          [
            inserted.id,
            representativeIdDocument.buffer,
            representativeIdDocument.filename,
            representativeIdDocument.mime,
            proofOfAddressDocument.buffer,
            proofOfAddressDocument.filename,
            proofOfAddressDocument.mime,
          ]
        );
      }

      if (hasRepresentativeAuthorityFields) {
        await t.none(
          `
          update church_onboarding_requests
          set
            representative_authority_type = $2,
            representative_authority_confirmed_at = now(),
            representative_authorization_document = $3,
            representative_authorization_filename = $4,
            representative_authorization_mime = $5,
            updated_at = now()
          where id = $1
          `,
          [
            inserted.id,
            representativeAuthorityType,
            representativeAuthorizationDocument?.buffer || null,
            representativeAuthorizationDocument?.filename || null,
            representativeAuthorizationDocument?.mime || null,
          ]
        );
      }

      if (hasOnboardingLaunchFunds) {
        await t.none(
          `
          update church_onboarding_requests
          set launch_funds = $2::jsonb, updated_at = now()
          where id = $1
          `,
          [inserted.id, JSON.stringify(launchFunds)]
        );
      }
      if (churchLifeOnly && hasOnboardingChurchLifeOnly) {
        await t.none("update church_onboarding_requests set church_life_only = true, updated_at = now() where id = $1", [inserted.id]);
      }

      await t.none(
        `
        update church_onboarding_requests
        set service_schedule = $2::jsonb, updated_at = now()
        where id = $1
        `,
        [inserted.id, JSON.stringify(serviceSchedule)]
      );

      if (registrationNumber || representativeIdNumber) {
        await t.none(
          `update church_onboarding_requests set registration_number = nullif($2, ''), representative_id_number = nullif($3, ''), updated_at = now() where id = $1`,
          [inserted.id, registrationNumber || "", representativeIdNumber || ""]
        );
      }

      if (hasBankProofFreshnessConfirmed && paystackConnectRequested && bankProofFreshnessConfirmed) {
        await t.none(
          `
          update church_onboarding_requests
          set bank_proof_freshness_confirmed_at = now(), updated_at = now()
          where id = $1
          `,
          [inserted.id]
        );
      }

      return inserted;
    });

    // The application is saved by now. If the code cannot be emailed (a mistyped or refused address), say so with the
    // 201 rather than a 500: a 500 here made people submit again and file the same church twice.
    // check the bank account with Paystack now, with the numbers just given, so the owner's review opens on a result
    // instead of a Verify button (runs after the reply; a Paystack hiccup leaves it for Verify, never fails sign-up)
    setImmediate(() => { autoCheckOnboardingBank(db, row.id).catch(() => {}); });

    let emailDelivery = null;
    let emailDeliveryFailed = false;
    if (emailConfirmed) {
      // already confirmed in the form: the application arrives verified, and the church gets the "we are reviewing it"
      // email it used to get after typing the code
      await db.none(
        `update church_onboarding_requests set admin_email_verified = true, admin_email_verified_at = now(),
           admin_email_verification_token_hash = null, admin_email_verification_code_hash = null,
           admin_email_verification_expires_at = null, updated_at = now() where id = $1`,
        [row.id]
      );
      await db.none("delete from onboarding_email_checks where email = $1", [String(adminEmail).toLowerCase()]).catch(() => {});
      try { await sendChurchOnboardingPendingReviewEmail({ requestId: row.id }); }
      catch (err) { console.error("[public/church-onboarding] pending-review email failed", err?.message || err); }
    } else {
      try {
        emailDelivery = await sendChurchOnboardingVerificationEmail({
          requestId: row.id,
          churchName,
          adminFullName,
          adminEmail,
          challenge,
        });
      } catch (err) {
        emailDeliveryFailed = true;
        console.error("[public/church-onboarding] verification email failed; application saved", row.id, err?.message || err);
      }
    }

    try {
      await sendChurchOnboardingInternalNotification({
        requestId: row.id,
        churchName,
        requestedJoinCode,
        adminFullName,
        adminEmail,
        adminPhone,
        churchSizeCategory,
        subscriptionPlanCode,
        paystackConnectRequested,
        settlementBankName,
        settlementAccountNumber,
        emailVerified: emailConfirmed,
      });
    } catch (err) {
      console.error("[public/church-onboarding] internal notification failed", err?.message || err, err?.stack);
    }
    // the rep whose church this is gets their congratulation email now (and once more shortly, in case another CRM
    // sync held the lock at that moment); it never holds up or fails the sign-up
    for (const wait of [1500, 30000]) {
      const timer = setTimeout(() => { Promise.resolve(salesSignupHook.run?.()).catch(() => {}); }, wait);
      timer.unref?.();
    }

    return res.status(201).json({
      data: {
        id: row.id,
        requestedJoinCode: row.requestedJoinCode,
        verificationStatus: row.verificationStatus,
        churchAddressLine1,
        churchAddressLine2,
        churchCity,
        churchProvince,
        churchPostalCode,
        churchCountry,
        churchContactName,
        churchContactPhone,
        churchContactEmail,
        pastorFullName,
        pastorPhone,
        pastorEmail,
        adminEmail,
        adminEmailVerified: emailConfirmed,
        churchSizeCategory,
        churchSizeCategoryLabel: onboardingChurchSizeCategoryLabel(churchSizeCategory),
        subscriptionPlanCode,
        subscriptionPlanLabel: onboardingSubscriptionPlanLabel(subscriptionPlanCode),
        payfastConnectRequested,
        payfastConnectStatus: payfastConnectRequested ? "pending" : null,
        payfastMerchantIdMasked: payfastConnectRequested
          ? maskSecret(payfastMerchantId, { prefix: 3, suffix: 2 })
          : "",
        paystackConnectRequested,
        primaryBankName: paystackConnectRequested ? settlementBankName : "",
        bankAccountLast4: paystackConnectRequested ? settlementAccountNumber.slice(-4) : "",
        bankConfirmationFilename: persistedBankConfirmationDocument.filename,
        representativeIdFilename: representativeIdDocument.filename,
        proofOfAddressFilename: proofOfAddressDocument.filename,
        representativeAuthorityType,
        representativeAuthorityConfirmedAt: new Date().toISOString(),
        representativeAuthorizationFilename: representativeAuthorizationDocument?.filename || "",
        churchLogoFilename: churchLogoDocument?.filename || "",
        launchFunds,
      },
      meta: {
        createdAt: row.createdAt,
        verificationRequired: !emailConfirmed,
        paymentsActivationRequested: payfastConnectRequested || paystackConnectRequested,
        verification: {
          channel: "email",
          email: adminEmail,
          expiresAt: challenge.expiresAt.toISOString(),
          provider: emailDelivery?.delivery?.provider || "log",
          delivered: !emailDeliveryFailed,
          ...(emailDeliveryFailed
            ? { notice: "Your application is saved, but we could not email the code. Check the address, then use Resend code." }
            : {}),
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
    await notifyOwnerSignupVerified(requestId);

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
      await notifyOwnerSignupVerified(requestId);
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
    const hasOnboardingChurchSizeCategory = await hasColumn(
      "church_onboarding_requests",
      "church_size_category"
    ).catch(() => false);
    const hasOnboardingBankAccounts = await hasTable("church_onboarding_bank_accounts").catch(() => false);
    const hasOnboardingLogo = await hasColumn("church_onboarding_requests", "church_logo_filename").catch(() => false);
    const hasOnboardingLaunchFunds = await hasColumn("church_onboarding_requests", "launch_funds").catch(() => false);
    const hasOnboardingChurchLifeOnly = await hasColumn("church_onboarding_requests", "church_life_only").catch(() => false);
    const hasOnboardingProfileDetails = await hasColumn(
      "church_onboarding_requests",
      "church_address_line1"
    ).catch(() => false);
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

    const row = await db.oneOrNone(
      `
      select
        id,
        church_name as "churchName",
        requested_join_code as "requestedJoinCode",
        ${
          hasOnboardingProfileDetails
            ? `church_address_line1 as "churchAddressLine1",
        church_address_line2 as "churchAddressLine2",
        church_city as "churchCity",
        church_province as "churchProvince",
        church_postal_code as "churchPostalCode",
        church_country as "churchCountry",
        church_contact_name as "churchContactName",
        church_contact_phone as "churchContactPhone",
        church_contact_email as "churchContactEmail",
        pastor_full_name as "pastorFullName",
        pastor_phone as "pastorPhone",
        pastor_email as "pastorEmail",`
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
        admin_full_name as "adminFullName",
        admin_phone as "adminPhone",
        admin_email as "adminEmail",
        ${
          hasOnboardingSubscriptionPlan
            ? 'subscription_plan_code as "subscriptionPlanCode",'
            : `'GROWTH_MONTHLY'::text as "subscriptionPlanCode",`
        }
        ${
          hasOnboardingChurchSizeCategory
            ? 'church_size_category as "churchSizeCategory",'
            : 'null::text as "churchSizeCategory",'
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
          hasOnboardingComplianceDocuments
            ? `representative_id_filename as "representativeIdFilename",
        representative_id_mime as "representativeIdMime",
        octet_length(representative_id_document) as "representativeIdBytes",
        proof_of_address_filename as "proofOfAddressFilename",
        proof_of_address_mime as "proofOfAddressMime",
        octet_length(proof_of_address_document) as "proofOfAddressBytes",`
            : `null::text as "representativeIdFilename",
        null::text as "representativeIdMime",
        null::int as "representativeIdBytes",
        null::text as "proofOfAddressFilename",
        null::text as "proofOfAddressMime",
        null::int as "proofOfAddressBytes",`
        }
        bank_confirmation_filename as "bankConfirmationFilename",
        bank_confirmation_mime as "bankConfirmationMime",
        octet_length(bank_confirmation_document) as "bankConfirmationBytes",
        ${
          hasRepresentativeAuthorityFields
            ? `representative_authority_type as "representativeAuthorityType",
        representative_authority_confirmed_at as "representativeAuthorityConfirmedAt",
        representative_authorization_filename as "representativeAuthorizationFilename",
        representative_authorization_mime as "representativeAuthorizationMime",
        octet_length(representative_authorization_document) as "representativeAuthorizationBytes",`
            : `null::text as "representativeAuthorityType",
        null::timestamptz as "representativeAuthorityConfirmedAt",
        null::text as "representativeAuthorizationFilename",
        null::text as "representativeAuthorizationMime",
        null::int as "representativeAuthorizationBytes",`
        }
        ${
          hasOnboardingLogo
            ? 'church_logo_filename as "churchLogoFilename", church_logo_mime as "churchLogoMime", octet_length(church_logo_document) as "churchLogoBytes",'
            : 'null::text as "churchLogoFilename", null::text as "churchLogoMime", null::int as "churchLogoBytes",'
        }
        ${
          hasOnboardingLaunchFunds
            ? 'launch_funds as "launchFunds",'
            : `'["general","tithe"]'::jsonb as "launchFunds",`
        }
        ${
          hasBankProofFreshnessConfirmed
            ? 'bank_proof_freshness_confirmed_at as "bankProofFreshnessConfirmedAt",'
            : 'null::timestamptz as "bankProofFreshnessConfirmedAt",'
        }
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
        ${
          hasOnboardingBankAccounts
            ? `(select count(*)::int from church_onboarding_bank_accounts ba where ba.request_id = church_onboarding_requests.id) as "bankAccountsCount",
        (select ba.bank_name from church_onboarding_bank_accounts ba where ba.request_id = church_onboarding_requests.id and ba.is_primary = true order by ba.created_at asc limit 1) as "primaryBankName",
        (select right(ba.account_number, 4) from church_onboarding_bank_accounts ba where ba.request_id = church_onboarding_requests.id and ba.is_primary = true order by ba.created_at asc limit 1) as "bankAccountLast4",`
            : `0::int as "bankAccountsCount",
        null::text as "primaryBankName",
        null::text as "bankAccountLast4",`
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

    // Anyone holding the link (an emailed ?requestId=…) can open this, so it answers only what the website's status
    // box shows: no names, phone numbers, emails, addresses or file names (security scan, founder 2026-11-03: 'yes fix all').
    // The document fields stay as true/false so the page's "N received" count still works.
    return res.json({
      data: {
        id: row.id,
        churchName: row.churchName,
        verificationStatus: normalizeVerificationStatus(row.verificationStatus),
        subscriptionPlanCode: normalizeOnboardingSubscriptionPlanCode(row?.subscriptionPlanCode),
        subscriptionPlanLabel: onboardingSubscriptionPlanLabel(row?.subscriptionPlanCode),
        churchSizeCategory: normalizeOnboardingChurchSizeCategory(row?.churchSizeCategory),
        churchSizeCategoryLabel: onboardingChurchSizeCategoryLabel(row?.churchSizeCategory),
        adminEmailVerified: Boolean(row.adminEmailVerified),
        primaryBankName: row.primaryBankName || "",
        bankAccountsCount: Number(row?.bankAccountsCount || 0),
        paystackConnectRequested: Number(row?.bankAccountsCount || 0) > 0,
        cipcFilename: Boolean(row.cipcFilename),
        representativeIdFilename: Boolean(row.representativeIdFilename),
        proofOfAddressFilename: Boolean(row.proofOfAddressFilename),
        bankConfirmationFilename: Boolean(row.bankConfirmationFilename),
        createdAt: row.createdAt,
        verifiedAt: row.verifiedAt,
      },
    });
  } catch (err) {
    console.error("[public/church-onboarding] get", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load onboarding request" });
  }
});

router.get("/forms/context", async (req, res) => {
  try {
    const joinCode = normalize(req.query?.joinCode).toUpperCase();
    const organizerSlug = normalizeSlug(req.query?.organizerSlug || "", "");
    const formSlug = normalizeSlug(req.query?.slug || req.query?.form || "", "");
    if (!formSlug) return res.status(400).json({ error: "slug is required." });
    if (!joinCode && !organizerSlug) {
      return res.status(400).json({ error: "joinCode or organizerSlug is required." });
    }

    let row = null;
    if (organizerSlug) {
      row = await db.oneOrNone(
        `
        select
          f.*,
          o.name as "organizerName",
          o.slug as "organizerSlug",
          o.status as "organizerStatus",
          o.country,
          o.city
        from churpay_forms f
        join churpay_form_organizers o on o.id = f.organizer_id
        where f.owner_type = 'ORGANIZER'
          and lower(o.slug) = lower($1)
          and lower(f.slug) = lower($2)
          and f.status = 'PUBLISHED'
          and f.visibility = 'PUBLIC'
          and coalesce(o.status, 'REQUESTED') <> 'REJECTED'
          and (f.starts_at is null or f.starts_at <= now())
          and (f.ends_at is null or f.ends_at >= now())
        limit 1
        `,
        [organizerSlug, formSlug]
      );
      if (!row) row = await ensureBuiltInOrganizerForm(organizerSlug, formSlug);
    } else {
      row = await db.oneOrNone(
        `
        select
          f.*,
          c.name as "churchName",
          c.join_code as "joinCode",
          c.logo_url as "churchLogoUrl"
        from churpay_forms f
        join churches c on c.id = f.church_id and coalesce(c.active, true) = true
        where f.owner_type = 'CHURCH'
          and upper(c.join_code) = upper($1)
          and lower(f.slug) = lower($2)
          and f.status = 'PUBLISHED'
          and f.visibility = 'PUBLIC'
          and (f.starts_at is null or f.starts_at <= now())
          and (f.ends_at is null or f.ends_at >= now())
        limit 1
        `,
        [joinCode, formSlug]
      );
      if (!row) row = await ensureBuiltInChurchForm(joinCode, formSlug);
      if (!row) {
        const closed = await db.oneOrNone(
          `select f.title, f.ends_at as "endsAt" from churpay_forms f join churches c on c.id = f.church_id
           where f.owner_type = 'CHURCH' and upper(c.join_code) = upper($1) and lower(f.slug) = lower($2) and f.status = 'PUBLISHED' and f.ends_at is not null and f.ends_at < now() limit 1`,
          [joinCode, formSlug]
        );
        if (closed) return res.status(410).json({ error: `${closed.title} has closed.`, closed: true, endsAt: closed.endsAt });
      }
    }

    const form = normalizeFormRow(row);
    if (!form) return res.status(404).json({ error: "Form not found." });
    const amountDue = formAmountDue(form);
    const paymentRequired = formPaymentRequired(form);
    const paymentReviewRequired = formPaymentReviewRequired(form);
    // the form's poster, when the church gave it one (2026-11-24); a missing table only means no poster
    const posterRow = row?.id
      ? await db.oneOrNone("select updated_at from churpay_form_posters where form_id = $1", [row.id]).catch(() => null)
      : null;
    return res.json({
      data: {
        form,
        meta: {
          posterUrl: posterRow ? `/api/public/forms/${row.id}/poster?v=${new Date(posterRow.updated_at).getTime()}` : null,
          publicUrl: organizerSlug
            ? `${normalizeApiBaseUrl()}/forms/o/${encodeURIComponent(form.owner.organizerSlug || organizerSlug)}/${encodeURIComponent(form.slug)}`
            : `${normalizeApiBaseUrl()}/forms/${encodeURIComponent(form.owner.joinCode || joinCode)}/${encodeURIComponent(form.slug)}`,
          amountDue,
          amountTotal: Number(form.amount || 0) > 0 ? toCurrencyNumber(form.amount) : null,
          depositPercent: Number(form.depositPercent || 0),
          paymentRequired,
          paymentReviewRequired,
          allowEdit: formEditAllowed(form),
          closesAt: form.endsAt || null,
        },
      },
    });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Churpay Forms are not available yet. Run migrations and retry." });
    }
    console.error("[public/forms/context]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load form." });
  }
});

router.get("/forms/organizers/:slug", async (req, res) => {
  try {
    const organizerSlug = normalizeSlug(req.params?.slug, "");
    if (!organizerSlug) return res.status(400).json({ error: "Organizer slug is required." });

    const organizer = await db.oneOrNone(
      `
      select
        slug,
        name,
        organization_type as "organizationType",
        status,
        country,
        city,
        created_at as "createdAt",
        updated_at as "updatedAt"
      from churpay_form_organizers
      where slug = $1
        and coalesce(status, 'REQUESTED') <> 'REJECTED'
      limit 1
      `,
      [organizerSlug]
    );
    if (!organizer) return res.status(404).json({ error: "Organizer not found." });

    const forms = await db.any(
      `
      select
        slug,
        title,
        description,
        form_type as "formType",
        currency,
        coalesce(amount, 0)::numeric as amount,
        coalesce(deposit_percent, 0)::numeric as "depositPercent",
        payment_mode as "paymentMode",
        updated_at as "updatedAt"
      from churpay_forms
      where organizer_id = (
        select id from churpay_form_organizers where slug = $1 limit 1
      )
        and owner_type = 'ORGANIZER'
        and status = 'PUBLISHED'
        and visibility = 'PUBLIC'
      order by updated_at desc
      limit 30
      `,
      [organizerSlug]
    );

    return res.json({
      data: {
        organizer,
        forms: forms.map((row) => ({
          ...row,
          amount: Number(row.amount || 0),
          depositPercent: Number(row.depositPercent || 0),
          url: `${normalizeApiBaseUrl()}/forms/o/${encodeURIComponent(organizer.slug)}/${encodeURIComponent(row.slug)}`,
        })),
        meta: {
          verificationRequired: String(organizer.status || "").toUpperCase() !== "APPROVED",
        },
      },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Organizer not found." });
    console.error("[public/forms/organizers]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load organizer." });
  }
});

router.post("/forms/organizer-requests", async (req, res) => {
  try {
    const name = normalize(req.body?.name || req.body?.organizerName).slice(0, 160);
    const contactName = normalize(req.body?.contactName || req.body?.fullName).slice(0, 160);
    const contactEmail = validateEmail(req.body?.contactEmail || req.body?.email);
    const contactPhone = normalizePhone(req.body?.contactPhone || req.body?.phone);
    const organizationType = normalize(req.body?.organizationType || "MINISTRY")
      .toUpperCase()
      .replace(/[^A-Z_]/g, "_")
      .slice(0, 40) || "MINISTRY";
    const country = normalize(req.body?.country || "South Africa").slice(0, 120);
    const city = normalize(req.body?.city).slice(0, 120);
    const eventTitle = normalize(req.body?.eventTitle).slice(0, 180);
    const notes = normalize(req.body?.notes).slice(0, 1000);
    if (!name || !contactName || (!contactEmail && !contactPhone)) {
      return res.status(400).json({ error: "Organizer name, contact name, and email or phone are required." });
    }
    const slug = normalizeSlug(req.body?.slug || name, "organizer");
    const row = await db.one(
      `
      insert into churpay_form_organizers (
        slug, name, organization_type, contact_name, contact_email, contact_phone, country, city, status, metadata
      ) values (
        $1,$2,$3,$4,nullif($5,''),nullif($6,''),$7,nullif($8,''),'REQUESTED',$9::jsonb
      )
      on conflict (slug) do update set
        name = excluded.name,
        organization_type = excluded.organization_type,
        contact_name = excluded.contact_name,
        contact_email = coalesce(excluded.contact_email, churpay_form_organizers.contact_email),
        contact_phone = coalesce(excluded.contact_phone, churpay_form_organizers.contact_phone),
        country = excluded.country,
        city = coalesce(excluded.city, churpay_form_organizers.city),
        metadata = churpay_form_organizers.metadata || excluded.metadata,
        updated_at = now()
      returning id, slug, name, status, created_at as "createdAt", updated_at as "updatedAt"
      `,
      [
        slug,
        name,
        organizationType,
        contactName,
        contactEmail,
        contactPhone,
        country,
        city,
        JSON.stringify({ source: "public_organizer_request", eventTitle, notes }),
      ]
    );
    return res.status(201).json({
      data: {
        organizer: row,
        accessUrl: `${normalizeApiBaseUrl()}/forms/o/${encodeURIComponent(row.slug)}`,
        nextStep: "Churpay will verify the organizer before enabling public payments.",
      },
    });
  } catch (err) {
    if (err?.code === "42P01") {
      return res.status(503).json({ error: "Churpay Forms are not available yet. Run migrations and retry." });
    }
    console.error("[public/forms/organizer-requests]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit organizer request." });
  }
});

function formAnswerText(value) {
  if (value === null || value === undefined) return "";
  if (typeof value === "boolean") return value ? "Yes" : "No";
  if (Array.isArray(value)) return value.map((item) => formAnswerText(item)).filter(Boolean).join(", ");
  if (typeof value === "object") return normalize(JSON.stringify(value)).slice(0, 300);
  return normalize(value).slice(0, 300);
}

function formAnswerRows(form, answers) {
  const raw = answers && typeof answers === "object" ? answers : {};
  const rows = [];
  const used = new Set();
  for (const field of form?.fields || []) {
    const key = Object.keys(raw).find((candidate) => normalizeSlug(candidate, "") === field.name);
    if (key === undefined) continue;
    used.add(key);
    const value = formAnswerText(raw[key]);
    if (value) rows.push([field.label, value]);
  }
  for (const key of Object.keys(raw)) {
    if (used.has(key)) continue;
    const value = formAnswerText(raw[key]);
    if (value) rows.push([key.replace(/[-_]+/g, " "), value]);
  }
  return rows;
}

function formPaymentWord(submission, checkoutUrl) {
  const status = normalize(submission?.paymentStatus).toUpperCase();
  if (status === "PAID") return "Paid";
  if (status === "PROOF_UPLOADED") return "Proof uploaded, awaiting review";
  if (status === "PENDING") return checkoutUrl ? "Payment pending, complete it below" : "Payment pending";
  if (status === "NOT_REQUIRED" || !status) return "No payment needed";
  return status.replace(/_/g, " ").toLowerCase();
}

/* Two emails per submission: a receipt to the person (when they gave an email) and a heads-up to the host's
   contact address (church contact/pastor email, or the organizer's). Both use the sunset email shell. */
async function sendFormSubmissionEmails({ form, formRow, submission, answers, fullName, email, phone, checkoutUrl, proofFileName, editUrl }) {
  const hostName = form.owner.churchName || form.owner.organizerName || "Your host";
  const title = normalize(form.title) || "Churpay form";
  const reference = normalize(submission?.receiptReference) || "";
  const amount = Number(submission?.amount || 0);
  const amountLabel = amount > 0 ? `${normalize(submission?.currency || form.currency || "ZAR")} ${amount.toFixed(2)}` : "";
  const answerRows = formAnswerRows(form, answers);
  const paymentWord = formPaymentWord(submission, checkoutUrl);
  const webBaseUrl = normalizeWebBaseUrl();
  const firstName = normalize(fullName).split(/\s+/)[0] || "";

  if (email) {
    const receipt = buildBrandedInfoEmail({
      subject: `Received: ${title}`,
      recipientName: firstName,
      headline: "We have your form",
      intro: `${hostName} has received your ${title}. Keep this reference for any questions.`,
      statusPill: amount > 0 && paymentWord !== "Paid" ? "PAYMENT PENDING" : "RECEIVED",
      details: [
        ["Reference", reference],
        ["Host", hostName],
        ...(amountLabel ? [["Amount", amountLabel]] : []),
        ["Payment", paymentWord],
        ...answerRows,
      ].filter((row) => row && row[1]),
      notes: [
        ...(proofFileName ? [`Proof of payment received: ${proofFileName}.`] : []),
        ...(editUrl && checkoutUrl ? [`Need to change an answer? Edit your form: ${editUrl}`] : []),
      ],
      actionLabel: checkoutUrl ? "Complete payment" : editUrl ? "Edit your answers" : "",
      actionUrl: checkoutUrl || editUrl || "",
      webBaseUrl,
      illustration: "cal",
    });
    await sendEmail({ to: email, ...receipt });
  }

  const hostEmail =
    validateEmail(formRow?.churchContactEmail) ||
    validateEmail(formRow?.churchPastorEmail) ||
    validateEmail(formRow?.organizerContactEmail);
  if (hostEmail && hostEmail !== email) {
    const portalUrl = `${normalizeApiBaseUrl()}/admin/portal#forms`;
    const notice = buildBrandedInfoEmail({
      subject: `New submission: ${title}`,
      recipientName: "Team",
      headline: "New form submission",
      intro: `${fullName || "Someone"} just completed ${title}.`,
      statusPill: amount > 0 ? paymentWord.toUpperCase() : "NEW",
      details: [
        ["Form", title],
        ["Name", fullName],
        ["Email", email || ""],
        ["Phone", phone || ""],
        ["Reference", reference],
        ...(amountLabel ? [["Amount", amountLabel]] : []),
        ["Payment", paymentWord],
        ...answerRows,
      ].filter((row) => row && row[1]),
      notes: proofFileName ? [`Proof of payment attached in Churpay: ${proofFileName}.`] : [],
      actionLabel: "Open in Churpay",
      actionUrl: portalUrl,
      webBaseUrl,
      illustration: "people",
    });
    await sendEmail({ to: hostEmail, ...notice });
  }
}

async function loadEditableFormSubmission(req, res) {
  const submissionId = normalize(req.params?.id);
  if (!isUuid(submissionId)) { res.status(400).json({ error: "Invalid submission id." }); return null; }
  if (!formEditTokenValid(submissionId, req.query?.token || req.body?.token)) { res.status(403).json({ error: "This edit link is not valid." }); return null; }
  const row = await db.oneOrNone(
    `
    select f.*, s.id as "submissionId", s.full_name as "fullName", s.email, s.phone, s.status as "submissionStatus", coalesce(s.answers, '{}'::jsonb) as answers,
      s.receipt_reference as "receiptReference", s.payment_status as "paymentStatus",
      c.name as "churchName", c.join_code as "joinCode", c.logo_url as "churchLogoUrl", o.name as "organizerName", o.slug as "organizerSlug"
    from churpay_form_submissions s
    join churpay_forms f on f.id = s.form_id
    left join churches c on c.id = f.church_id
    left join churpay_form_organizers o on o.id = f.organizer_id
    where s.id = $1
    limit 1
    `,
    [submissionId]
  );
  if (!row) { res.status(404).json({ error: "Submission not found." }); return null; }
  const form = normalizeFormRow(row);
  if (!formEditAllowed(form)) { res.status(410).json({ error: "This form no longer allows editing." }); return null; }
  if (["REJECTED", "CANCELLED"].includes(normalize(row.submissionStatus).toUpperCase())) { res.status(409).json({ error: "This submission can no longer be edited." }); return null; }
  return { row, form, submissionId };
}

router.get("/forms/submissions/:id", async (req, res) => {
  try {
    const loaded = await loadEditableFormSubmission(req, res);
    if (!loaded) return;
    const { row, form, submissionId } = loaded;
    const answers = row.answers && typeof row.answers === "object" ? row.answers : {};
    return res.json({
      data: {
        submission: { id: submissionId, fullName: row.fullName, email: row.email || "", phone: row.phone || "", answers, receiptReference: row.receiptReference, paymentStatus: row.paymentStatus },
        form,
        meta: { publicUrl: formPublicUrl(form), allowEdit: true, amountDue: formAmountDue(form), paymentRequired: formPaymentRequired(form), paymentReviewRequired: formPaymentReviewRequired(form) },
      },
    });
  } catch (err) {
    console.error("[public/forms/submissions:get]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load submission." });
  }
});

router.patch("/forms/submissions/:id", async (req, res) => {
  try {
    const loaded = await loadEditableFormSubmission(req, res);
    if (!loaded) return;
    const { row, form, submissionId } = loaded;
    const fullName = normalize(req.body?.fullName || req.body?.name || row.fullName).slice(0, 160);
    const email = validateEmail(req.body?.email ?? row.email);
    const phone = normalizePhone(req.body?.phone ?? row.phone);
    if (!fullName || (!email && !phone)) return res.status(400).json({ error: "Full name and email or phone are required." });
    const previous = row.answers && typeof row.answers === "object" ? row.answers : {};
    const keepFiles = {};
    for (const field of form.fields) if (field.type === "file" && previous[field.name]?.fileId) keepFiles[field.name] = previous[field.name];
    const shaped = normalizeFormAnswers(form, req.body?.answers, { keepFiles });
    if (shaped.error) return res.status(400).json({ error: shaped.error });
    if (shaped.missing.length) return res.status(400).json({ error: `Missing required field: ${shaped.missing[0]}` });
    await db.none(
      `update churpay_form_submissions set full_name = $2, email = nullif($3, ''), phone = nullif($4, ''), answers = $5::jsonb,
         metadata = coalesce(metadata, '{}'::jsonb) || $6::jsonb, updated_at = now() where id = $1`,
      [submissionId, fullName, email || "", phone || "", JSON.stringify(shaped.answers), JSON.stringify({ editedAt: new Date().toISOString() })]
    );
    const stored = await storeFormAnswerFiles(submissionId, shaped.answers, shaped.files);
    return res.json({ data: { submission: { id: submissionId, fullName, email: email || "", phone: phone || "", answers: stored, receiptReference: row.receiptReference }, nextStep: "Your answers are updated." } });
  } catch (err) {
    console.error("[public/forms/submissions:patch]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to update submission." });
  }
});

router.post("/forms/:formId/submissions", async (req, res) => {
  try {
    const formId = normalize(req.params?.formId);
    if (!isUuid(formId)) return res.status(400).json({ error: "Invalid formId." });

    const formRow = await db.oneOrNone(
      `
      select
        f.*,
        c.name as "churchName",
        c.join_code as "joinCode",
        c.contact_email as "churchContactEmail",
        c.pastor_email as "churchPastorEmail",
        o.name as "organizerName",
        o.slug as "organizerSlug",
        o.status as "organizerStatus",
        o.contact_email as "organizerContactEmail",
        coalesce(o.country, 'South Africa') as country,
        o.city
      from churpay_forms f
      left join churches c on c.id = f.church_id
      left join churpay_form_organizers o on o.id = f.organizer_id
      where f.id = $1
        and f.status = 'PUBLISHED'
        and f.visibility = 'PUBLIC'
      limit 1
      `,
      [formId]
    );
    const form = normalizeFormRow(formRow);
    if (!form) return res.status(404).json({ error: "Form not found." });

    const fullName = normalize(req.body?.fullName || req.body?.name).slice(0, 160);
    const email = validateEmail(req.body?.email);
    const phone = normalizePhone(req.body?.phone);
    if (form.endsAt && new Date(form.endsAt).getTime() < Date.now()) {
      return res.status(410).json({ error: `${form.title} has closed.`, closed: true });
    }
    const shaped = normalizeFormAnswers(form, req.body?.answers);
    if (shaped.error) return res.status(400).json({ error: shaped.error });
    const answers = shaped.answers;
    const answerFiles = shaped.files;
    const proofDocument = parseUploadedDocument(req.body?.proofDocument || req.body?.proofFile || req.body?.popDocument, "payment-proof");
    if (proofDocument?.error) return res.status(400).json({ error: proofDocument.error });
    const proofFileName = proofDocument?.filename || sanitizeFilename(req.body?.proofFileName || "");
    const proofUrl = normalize(req.body?.proofUrl || "").slice(0, 1000);
    const amount = formAmountDue(form);
    const paymentRequired = formPaymentRequired(form);

    if (!fullName || (!email && !phone)) {
      return res.status(400).json({ error: "Full name and email or phone are required." });
    }
    if (shaped.missing.length) {
      return res.status(400).json({ error: `Missing required field: ${shaped.missing[0]}` });
    }

    const needsProof = formPaymentReviewRequired(form);
    const needsCheckout = formPaystackCheckoutRequired(form) && !needsProof;
    let checkoutFund = null;
    let checkoutProvider = null;
    if (needsCheckout) {
      if (form.ownerType !== "CHURCH" || !isUuid(form.owner?.churchId)) {
        return res.status(400).json({
          error: "Secure checkout is only available for verified church forms right now. Use proof of payment review for standalone organizer forms.",
        });
      }
      if (!email) {
        return res.status(400).json({ error: "Email is required for secure checkout." });
      }
      checkoutFund = await resolveFormPaymentFund(form);
      if (!checkoutFund) {
        return res.status(503).json({ error: "This church needs an active fund before form payments can start." });
      }
      checkoutProvider = await PaymentGatewayFactory.resolveProvider(form.owner.churchId);
    }

    const hasProof = Boolean(proofFileName || proofUrl || proofDocument?.buffer);
    const paymentStatus = needsProof && hasProof
      ? "PROOF_UPLOADED"
      : needsProof || paymentRequired
        ? "PENDING"
        : "NOT_REQUIRED";
    const status = paymentStatus === "PROOF_UPLOADED" ? "PAYMENT_REVIEW" : "SUBMITTED";
    const receiptReference = makeFormReceiptReference();
    const row = await db.one(
      `
      insert into churpay_form_submissions (
        form_id, full_name, email, phone, status, answers, currency, amount,
        payment_status, payment_method, proof_file_name, proof_url, proof_document, proof_mime, receipt_reference, metadata
      ) values (
        $1,$2,nullif($3,''),nullif($4,''),$5,$6::jsonb,$7,$8,$9,$10,nullif($11,''),nullif($12,''),$13,$14,$15,$16::jsonb
      )
      returning
        id, form_id as "formId", full_name as "fullName", email, phone, status, currency, amount,
        payment_status as "paymentStatus", payment_method as "paymentMethod",
        payment_intent_id as "paymentIntentId", receipt_reference as "receiptReference", created_at as "createdAt"
      `,
      [
        form.id,
        fullName,
        email,
        phone,
        normalizeFormStatus(status),
        JSON.stringify(answers),
        form.currency || "ZAR",
        amount,
        normalizePaymentStatus(paymentStatus),
        needsCheckout ? "PAYSTACK" : needsProof ? "POP" : null,
        proofFileName,
        proofUrl,
        proofDocument?.buffer || null,
        proofDocument?.mime || null,
        receiptReference,
        JSON.stringify({
          source: "public_forms",
          ownerType: form.ownerType,
          paymentPlan: {
            mode: form.paymentMode || "NONE",
            amountTotal: Number(form.amount || 0) > 0 ? toCurrencyNumber(form.amount) : null,
            amountDue: amount,
            depositPercent: Number(form.depositPercent || 0),
            proofReceived: hasProof,
          },
        }),
      ]
    );
    let submission = row;
    let checkout = null;
    let checkoutError = null;
    const storedAnswers = await storeFormAnswerFiles(row.id, answers, answerFiles);
    const editUrl = formEditUrl(form, row.id);

    if (needsCheckout) {
      const pricing = await buildFeeBreakdown(amount, form.owner.churchId);
      const mPaymentId = makeMpaymentId();
      const itemName = sanitizeItemName(`${form.title} - ${checkoutFund.name}`);
      const metadata = {
        source: FORM_PAYMENT_SOURCE,
        formId: form.id,
        formSlug: form.slug,
        formTitle: form.title,
        submissionId: row.id,
        receiptReference,
        churchId: form.owner.churchId,
        churchName: form.owner.churchName,
        joinCode: form.owner.joinCode,
        fundId: checkoutFund.id,
        fundName: checkoutFund.name,
        ownerType: form.ownerType,
        amountTotal: Number(form.amount || 0) > 0 ? toCurrencyNumber(form.amount) : null,
        amountDue: amount,
        depositPercent: Number(form.depositPercent || 0),
      };
      const intent = await db.one(
        `
        insert into payment_intents (
          church_id, fund_id, amount, currency, status,
          member_name, member_phone,
          payer_name, payer_phone, payer_email, payer_type,
          channel, provider, provider_payment_id, m_payment_id, item_name,
          platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
          source, service_date, notes, provider_intent_ref, metadata,
          created_at, updated_at
        ) values (
          $1,$2,$3,'ZAR','PENDING',
          $4,$5,
          $4,$5,$6,'form_submitter',
          'web',$7,null,$8,$9,
          $10,$11,$12,$13,$14,$15,
          $16,current_date,$17,$8,$18::jsonb,
          now(),now()
        )
        returning
          id,
          m_payment_id as "mPaymentId",
          amount,
          amount_gross as "amountGross",
          item_name as "itemName"
        `,
        [
          form.owner.churchId,
          checkoutFund.id,
          pricing.amount,
          fullName,
          phone || null,
          email || null,
          checkoutProvider,
          mPaymentId,
          itemName,
          pricing.platformFeeAmount,
          pricing.platformFeePct,
          pricing.platformFeeFixed,
          pricing.amountGross,
          pricing.superadminCutAmount,
          pricing.superadminCutPct,
          FORM_PAYMENT_SOURCE,
          `Churpay form payment ${receiptReference}`,
          JSON.stringify(metadata),
        ]
      );

      submission = await db.one(
        `
        update churpay_form_submissions
        set
          payment_intent_id = $2,
          payment_method = 'PAYSTACK',
          metadata = coalesce(metadata, '{}'::jsonb) || $3::jsonb,
          updated_at = now()
        where id = $1
        returning
          id, form_id as "formId", full_name as "fullName", email, phone, status, currency, amount,
          payment_status as "paymentStatus", payment_method as "paymentMethod",
          payment_intent_id as "paymentIntentId", receipt_reference as "receiptReference", created_at as "createdAt"
        `,
        [
          row.id,
          intent.id,
          JSON.stringify({
            paystack: {
              paymentIntentId: intent.id,
              mPaymentId,
              fundId: checkoutFund.id,
              fundName: checkoutFund.name,
            },
          }),
        ]
      );

      const callbacks = getPaymentCallbackUrls(intent.id, mPaymentId, checkoutProvider);
      try {
        const checkoutResult = await createCheckoutWithGateway(form.owner.churchId, {
          amount: pricing.amountGross,
          currency: "ZAR",
          source: FORM_PAYMENT_SOURCE,
          platformFeeAmount: pricing.platformFeeAmount,
          metadata: {
            ...metadata,
            paymentIntentId: intent.id,
            mPaymentId,
          },
          providerIntentRef: mPaymentId,
          itemName,
          churchName: form.owner.churchName,
          fundName: checkoutFund.name,
          returnUrl: callbacks.returnUrl,
          cancelUrl: callbacks.cancelUrl,
          notifyUrl: callbacks.notifyUrl,
          reference1: form.owner.churchId,
          reference2: form.id,
          reference3: row.id,
          reference4: FORM_PAYMENT_SOURCE,
          payerName: fullName || undefined,
          payerEmail: email || undefined,
        });
        checkout = {
          checkoutUrl: checkoutResult.checkoutUrl,
          paymentUrl: checkoutResult.checkoutUrl,
          paymentIntentId: intent.id,
          mPaymentId,
          provider: checkoutResult.provider || checkoutProvider || DEFAULT_PAYMENT_PROVIDER,
          pricing: {
            formAmount: pricing.amount,
            churpayFee: pricing.platformFeeAmount,
            totalCharged: pricing.amountGross,
            feeRate: pricing.platformFeePct,
            feeFixed: pricing.platformFeeFixed,
            tierCode: pricing.platformFeeTierCode,
            tierLabel: pricing.platformFeeTierLabel,
          },
        };
      } catch (err) {
        if (!isCheckoutProviderUnavailableError(err)) throw err;
        checkoutError = {
          code: err?.code || "PAYMENT_PROVIDER_UNAVAILABLE",
          message: err?.message || "Secure checkout is not available for this form right now.",
        };
      }
    }

    // Best-effort: receipt to the person, heads-up to the host. Never blocks the response.
    sendFormSubmissionEmails({
      form,
      formRow,
      submission,
      answers: storedAnswers,
      fullName,
      email,
      phone,
      checkoutUrl: checkout?.checkoutUrl || "",
      proofFileName,
      editUrl,
    }).catch((err) => console.error("[public/forms/submissions] notify failed", err?.message || err));

    return res.status(201).json({
      data: {
        submission,
        form: {
          id: form.id,
          title: form.title,
          ownerType: form.ownerType,
          ownerName: form.owner.churchName || form.owner.organizerName || "",
        },
        checkout,
        checkoutUrl: checkout?.checkoutUrl || null,
        paymentUrl: checkout?.paymentUrl || null,
        editUrl: editUrl || null,
        checkoutError,
        nextStep: checkout?.checkoutUrl
          ? "Continue to secure checkout to complete payment."
          : checkoutError
            ? "Your details were saved, but secure checkout is not available right now. The host can review this payment from Churpay."
            : submission.paymentStatus === "PROOF_UPLOADED"
              ? "Churpay will show this submission for payment review."
              : submission.paymentStatus === "PENDING"
                ? "Payment is still pending before confirmation."
                : "Submission received.",
      },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Churpay Forms are not available yet. Run migrations and retry." });
    }
    console.error("[public/forms/submissions]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to submit form." });
  }
});

router.get("/give/context", async (req, res) => {
  try {
    const joinCode = normalize(req.query?.joinCode).toUpperCase();
    const fundCode = normalize(req.query?.fund).toLowerCase();
    const projectKey = normalize(req.query?.project).toLowerCase();
    const amount = req.query?.amount;
    if (!joinCode) return res.status(400).json({ error: "joinCode is required" });

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode", created_at as "createdAt", nullif(trim(coalesce(logo_url, '')), '') as "logoUrl"
       from churches
       where upper(join_code)=upper($1)`,
      [joinCode]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    await ensureRequiredChurchFunds(church.id);

    let funds = await db.manyOrNone(
      `select id, code, name, coalesce(active, true) as active, created_at as "createdAt"
       from funds
       where church_id=$1 and coalesce(active, true)=true
       order by
         case lower(code)
           when 'general' then 0
           when 'tithe' then 1
           else 2
         end,
         name asc`,
      [church.id]
    );

    if (!funds.length) {
      await ensureRequiredChurchFunds(church.id);
      funds = await db.manyOrNone(
        `select id, code, name, coalesce(active, true) as active, created_at as "createdAt"
         from funds
         where church_id=$1 and coalesce(active, true)=true
         order by
           case lower(code)
             when 'general' then 0
             when 'tithe' then 1
             else 2
           end,
           name asc`,
        [church.id]
      );
    }

    let selectedProject = null;
    if (projectKey) {
      selectedProject = await db.oneOrNone(
        `
        with dedicated_funds as (
          -- a fund counts toward a project only when it serves that one project, so nothing is claimed twice
          select fund_id
          from church_projects
          where fund_id is not null
          group by fund_id
          having count(*) = 1
        ),
        project_giving as (
          select
            cp.id as project_id,
            coalesce(sum(coalesce(t.amount, 0))::numeric, 0) as raised_amount,
            count(distinct coalesce(
              nullif(lower(trim(coalesce(t.payer_email, pi.payer_email, ''))), ''),
              nullif(regexp_replace(coalesce(t.payer_phone, pi.payer_phone, pi.member_phone, ''), '[^0-9]', '', 'g'), ''),
              nullif(t.reference, ''),
              t.id::text
            ))::int as giver_count
          from church_projects cp
          left join transactions t
            on t.church_id = cp.church_id
           and (
             t.project_id = cp.id
             or (
               -- gifts to the project's own fund count too: givers usually pick the fund, not the project
               t.project_id is null
               and cp.fund_id is not null
               and t.fund_id = cp.fund_id
               and exists (select 1 from dedicated_funds df where df.fund_id = cp.fund_id)
               and t.created_at >= coalesce(cp.starts_at, cp.created_at)
             )
           )
          left join payment_intents pi
            on pi.id = t.payment_intent_id
          where cp.church_id = $1
            and upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
            and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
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
          cp.title,
          cp.slug,
          cp.summary,
          cp.story,
          cp.cover_image_url as "coverImageUrl",
          coalesce(cp.image_urls, '[]'::jsonb) as "imageUrls",
          coalesce(cp.target_amount, 0)::numeric as "targetAmount",
          coalesce(pg.raised_amount, 0)::numeric as "raisedAmount",
          coalesce(pg.giver_count, 0)::int as "giverCount",
          coalesce(nullif(cp.currency, ''), 'ZAR') as currency,
          cp.ends_at as "endsAt",
          cp.created_at as "createdAt",
          f.id as "fundId",
          f.name as "fundName",
          f.code as "fundCode"
        from church_projects cp
        left join funds f
          on f.id = cp.fund_id
        left join project_giving pg
          on pg.project_id = cp.id
        where cp.church_id = $1
          and upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
          and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
          and (cp.starts_at is null or cp.starts_at <= now())
          and (cp.ends_at is null or cp.ends_at >= now())
          and (lower(cp.slug) = $2 or cp.id::text = $2)
        limit 1
        `,
        [church.id, projectKey]
      );
      if (selectedProject) {
        const target = Number(selectedProject.targetAmount || 0);
        const raised = Number(selectedProject.raisedAmount || 0);
        selectedProject.targetAmount = target;
        selectedProject.raisedAmount = raised;
        selectedProject.progressPercent = target > 0 ? Math.max(0, Math.min(100, Math.round((raised / target) * 100))) : null;
        selectedProject.progressLabel =
          selectedProject.progressPercent === null ? "Open-ended project" : `${selectedProject.progressPercent}% funded`;
      } else {
        return res.status(404).json({ error: "Project not found" });
      }
    }

    const projectFundFallback = selectedProject?.fundId
      ? { id: selectedProject.fundId, code: selectedProject.fundCode, name: selectedProject.fundName, active: true }
      : null;
    const selectedFund =
      (selectedProject?.fundId ? funds.find((f) => f.id === selectedProject.fundId) : null) ||
      projectFundFallback ||
      funds.find((f) => f.code === fundCode) ||
      funds.find((f) => f.code === "general") ||
      funds[0] ||
      null;

    const parsedAmount = amount ? parseAmount(amount) : null;

    const pricing = await readFeeConfigForChurch(church.id);
    const webLinkParams = new URLSearchParams();
    if (selectedFund?.code) webLinkParams.set("fund", selectedFund.code);
    if (selectedProject?.slug) {
      webLinkParams.set("project", selectedProject.slug);
      webLinkParams.set("story", "1");
    }
    const webLinkQuery = webLinkParams.toString();

    // the church's own look (cover photo, welcome line) so visitors see the same church header as members (2026-10-27)
    const look = await loadChurchLook(db, church.id).catch(() => null);
    res.json({
      data: {
        church: { ...church, coverUrl: look?.coverUrl || null, coverFocus: look?.coverFocus || null, welcomeLine: look?.welcomeLine || null },
        fund: selectedFund,
        funds,
        project: selectedProject,
        pricing,
        cashPricing: readCashFeeConfig(),
        suggestedAmount: parsedAmount,
        webLink: `${normalizeWebBaseUrl()}/g/${encodeURIComponent(church.joinCode)}${webLinkQuery ? `?${webLinkQuery}` : ""}`,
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
        c.logo_url as "churchLogoUrl",
        f.id as "fundId",
        f.code as "fundCode",
        f.name as "fundName",
        coalesce(f.active, true) as "fundActive",
        cp.id as "projectId",
        cp.slug as "projectSlug",
        cp.title as "projectTitle"
      from giving_links gl
      join churches c on c.id = gl.church_id
      join funds f on f.id = gl.fund_id
      left join church_projects cp on cp.id = gl.project_id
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

    const pricing = await readFeeConfigForChurch(row.churchId);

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
        church: { id: row.churchId, name: row.churchName, joinCode: row.churchJoinCode, logoUrl: row.churchLogoUrl || null },
        fund: { id: row.fundId, code: row.fundCode, name: row.fundName },
        project: row.projectId ? { id: row.projectId, slug: row.projectSlug, title: row.projectTitle } : null,
        pricing,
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
        coalesce(f.active,true) as "fundActive",
        cp.id as "projectId",
        cp.slug as "projectSlug",
        cp.title as "projectTitle",
        (
          cp.id is null
          or (
            upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
            and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
            and (cp.starts_at is null or cp.starts_at <= now())
            and (cp.ends_at is null or cp.ends_at >= now())
          )
        ) as "projectActive"
      from giving_links gl
      join churches c on c.id = gl.church_id
      join funds f on f.id = gl.fund_id
      left join church_projects cp on cp.id = gl.project_id and cp.church_id = gl.church_id and cp.fund_id = gl.fund_id
      where gl.token = $1
      limit 1
      `,
      [token]
    );
    if (!link) return res.status(404).json({ error: "Link not found" });
    if (!link.fundActive) return res.status(400).json({ error: "Fund is inactive" });
    if (!link.projectActive) return res.status(400).json({ error: "Project is no longer available for giving" });

    const expiresAtMs = new Date(link.expiresAt).getTime();
    if (Number.isFinite(expiresAtMs) && expiresAtMs <= Date.now()) return res.status(400).json({ error: "Link expired" });
    if (String(link.status || "").toUpperCase() !== "ACTIVE") return res.status(400).json({ error: "Link is not active" });
    if (Number(link.useCount || 0) >= Number(link.maxUses || 1)) return res.status(400).json({ error: "Link already used" });

    const amountType = normalizeAmountType(link.amountType);
    const amount = amountType === "OPEN" ? parseAmount(req.body?.amount) : toCurrencyNumber(link.amountFixed);
    if (!amount || amount <= 0) return res.status(400).json({ error: "Invalid amount" });

    const pricing = await buildFeeBreakdown(amount, link.churchId);
    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${link.churchName} - ${link.fundName}`);
    const nameFirst = payerName.split(/\s+/).filter(Boolean)[0] || "Guest";
    const checkoutProvider = await PaymentGatewayFactory.resolveProvider(link.churchId);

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
        'web',$22,null,$9,$10,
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
          projectId: link.projectId || null,
          projectSlug: link.projectSlug || null,
          projectTitle: link.projectTitle || null,
          givingLinkId: link.id,
          onBehalfOfMemberId: link.requesterMemberId || null,
        }),
        checkoutProvider,
      ]
    );

    const callbacks = getPaymentCallbackUrls(intent.id, mPaymentId, checkoutProvider);

    let checkoutResult = null;
    try {
      checkoutResult = await createCheckoutWithGateway(link.churchId, {
        amount: pricing.amountGross,
        currency: "ZAR",
        source: "SHARE_LINK",
        platformFeeAmount: pricing.platformFeeAmount,
        metadata: {
          paymentIntentId: intent.id,
          givingLinkId: link.id,
          fundId: link.fundId,
          fundName: link.fundName,
          projectId: link.projectId || undefined,
          projectSlug: link.projectSlug || undefined,
          projectTitle: link.projectTitle || undefined,
          churchId: link.churchId,
          churchName: link.churchName,
          onBehalfOfMemberId: link.requesterMemberId || null,
        },
        providerIntentRef: mPaymentId,
        itemName,
        churchName: link.churchName,
        fundName: link.fundName,
        returnUrl: callbacks.returnUrl,
        cancelUrl: callbacks.cancelUrl,
        notifyUrl: callbacks.notifyUrl,
        reference1: link.churchId,
        reference2: link.fundId,
        payerName: nameFirst,
        payerEmail: payerEmail || undefined,
      });
    } catch (err) {
      if (err?.code === "PAYFAST_NOT_CONNECTED" || err?.code === "PAYSTACK_NOT_CONNECTED") {
        // the owner's alert names the church instead of "Answered 503 without logging why" (2026-10-26: a giver on Raise Tabernacle, paused)
        console.error(`[give] a gift could not start: Paystack is not connected for church ${link.churchId} (paused, or never connected)`);
        return res.status(503).json({
          error: err?.paused ? err.message : "Payments are not activated for this church. Ask your church admin to connect Paystack.",
          code: "PAYSTACK_NOT_CONNECTED",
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
        pricing: {
          donationAmount: pricing.amount,
          churpayFee: pricing.platformFeeAmount,
          totalCharged: pricing.amountGross,
          feeRate: pricing.platformFeePct,
          feeFixed: pricing.platformFeeFixed,
          tierCode: pricing.platformFeeTierCode,
          tierLabel: pricing.platformFeeTierLabel,
        },
        currency: "ZAR",
        church: { id: link.churchId, name: link.churchName, joinCode: link.churchJoinCode },
        fund: { id: link.fundId, code: link.fundCode, name: link.fundName },
        project: link.projectId ? { id: link.projectId, slug: link.projectSlug, title: link.projectTitle } : null,
      },
      meta: {
        payerType: "on_behalf",
        provider: checkoutResult.provider || DEFAULT_PAYMENT_PROVIDER,
        mode: checkoutResult.mode || null,
        credentialSource: checkoutResult.credentialSource || "unknown",
        source: "SHARE_LINK",
      },
    });
  } catch (err) {
    console.error("[public/giving-links/pay]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to start payment" });
  }
});

router.get("/give/payment-methods", async (req, res) => {
  try {
    const church = await resolvePublicGivingChurchByJoinCode(req.query?.joinCode || req.query?.church || "");
    if (!church) return res.status(404).json({ error: "Church not found" });
    if (!(await ensureChurchAcceptsGiving(church.id, res))) return;

    const provider = await PaymentGatewayFactory.resolveProvider(church.id);
    return res.json({
      ok: true,
      church: { id: church.id, name: church.name, joinCode: church.joinCode },
      ...buildCheckoutPaymentMethodCapabilities({ provider }),
    });
  } catch (err) {
    if (Number(err?.statusCode || 0) >= 400 && Number(err?.statusCode || 0) < 600) {
      return res.status(Number(err.statusCode)).json({
        error: err?.message || "Payment methods are not available.",
        code: err?.code || "PAYMENT_METHODS_UNAVAILABLE",
      });
    }
    console.error("[public/give/payment-methods]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to load payment methods" });
  }
});

async function loadGivingHandoffMember(token) {
  const payload = verifyGivingHandoffToken(token);
  if (!payload) return null;
  const member = await db.oneOrNone(
    `
    select
      m.id,
      m.church_id as "churchId",
      m.full_name as "fullName",
      m.email,
      m.phone,
      m.paystack_authorization_code as "legacyAuthorizationCode",
      m.paystack_authorization_email as "legacyAuthorizationEmail",
      m.paystack_card_type as "legacyCardType",
      m.paystack_card_brand as "legacyCardBrand",
      m.paystack_card_last4 as "legacyCardLast4",
      m.paystack_card_exp_month as "legacyCardExpMonth",
      m.paystack_card_exp_year as "legacyCardExpYear",
      m.paystack_authorization_revoked_at as "legacyAuthorizationRevokedAt",
      c.name as "homeChurchName",
      c.join_code as "homeChurchJoinCode"
    from members m
    join churches c on c.id = m.church_id
    where m.id = $1 and m.church_id = $2
    limit 1
    `,
    [payload.memberId, payload.churchId]
  );
  return member || null;
}

async function listGivingHandoffPaymentMethods(member) {
  if (!member?.id) return [];
  let rows = [];
  try {
    rows = await db.manyOrNone(
      `
      select
        id,
        provider,
        authorization_code as "authorizationCode",
        authorization_email as "authorizationEmail",
        card_type as "cardType",
        card_brand as "cardBrand",
        card_last4 as "cardLast4",
        card_exp_month as "cardExpMonth",
        card_exp_year as "cardExpYear",
        is_default as "isDefault"
      from member_payment_methods
      where member_id=$1
        and provider='paystack'
        and revoked_at is null
        and coalesce(authorization_code, '') <> ''
      order by is_default desc, created_at desc
      `,
      [member.id]
    );
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") throw err;
  }

  if (
    rows.length === 0 &&
    member.legacyAuthorizationCode &&
    !member.legacyAuthorizationRevokedAt
  ) {
    rows.push({
      id: "legacy",
      provider: "paystack",
      authorizationCode: member.legacyAuthorizationCode,
      authorizationEmail: member.legacyAuthorizationEmail || member.email || "",
      cardType: member.legacyCardType || "",
      cardBrand: member.legacyCardBrand || "",
      cardLast4: member.legacyCardLast4 || "",
      cardExpMonth: member.legacyCardExpMonth || "",
      cardExpYear: member.legacyCardExpYear || "",
      isDefault: true,
    });
  }
  return rows;
}

function serializeGivingHandoffPaymentMethod(method) {
  return {
    id: String(method?.id || ""),
    provider: "paystack",
    cardType: method?.cardType || "",
    cardBrand: method?.cardBrand || "",
    cardLast4: method?.cardLast4 || "",
    cardExpMonth: method?.cardExpMonth || "",
    cardExpYear: method?.cardExpYear || "",
    isDefault: Boolean(method?.isDefault),
  };
}

async function resolveGivingHandoffPaymentMethod(member, paymentMethodId) {
  const methods = await listGivingHandoffPaymentMethods(member);
  const requestedId = String(paymentMethodId || "").trim();
  if (!requestedId) return methods[0] || null;
  return methods.find((method) => String(method.id || "") === requestedId) || null;
}

router.get("/give/handoff-context", async (req, res) => {
  try {
    const member = await loadGivingHandoffMember(req.query?.token || req.query?.s);
    if (!member) return res.status(401).json({ error: "Your secure giving session expired. Return to the Churpay app and try again." });

    const recipientChurch = await resolvePublicGivingChurchByJoinCode(req.query?.joinCode || "");
    if (!recipientChurch) return res.status(404).json({ error: "Church not found" });
    if (!(await ensureChurchAcceptsGiving(recipientChurch.id, res))) return;

    const provider = await PaymentGatewayFactory.resolveProvider(recipientChurch.id);
    const pricing = await resolveChurchPlatformFeeConfig(db, recipientChurch.id);
    const savedPaymentMethods = provider === "paystack"
      ? (await listGivingHandoffPaymentMethods(member)).map(serializeGivingHandoffPaymentMethod)
      : [];
    const recurringAvailable =
      provider === "paystack" &&
      Boolean(member.email) &&
      platformTierSupportsAdvancedFinance(pricing?.tierCode);

    return res.json({
      ok: true,
      member: {
        fullName: member.fullName || "",
        email: member.email || "",
        phone: member.phone || "",
      },
      prefill: {
        name: member.fullName || "",
        email: member.email || "",
        phone: member.phone || "",
      },
      homeChurch: {
        id: member.churchId,
        name: member.homeChurchName || "",
        joinCode: member.homeChurchJoinCode || "",
      },
      recipientChurch: {
        id: recipientChurch.id,
        name: recipientChurch.name,
        joinCode: recipientChurch.joinCode,
        isHomeChurch: recipientChurch.id === member.churchId,
      },
      savedPaymentMethods,
      capabilities: {
        identityLinked: true,
        saveCard: provider === "paystack" && Boolean(member.email),
        savedCard: provider === "paystack" && savedPaymentMethods.length > 0,
        recurring: recurringAvailable,
      },
      churchJoinCode: member.homeChurchJoinCode || "",
    });
  } catch (err) {
    console.error("[public/give/handoff-context]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

function parsePublicRecurringFrequency(value) {
  const normalized = String(value || "").trim().toLowerCase();
  if (normalized === "weekly" || normalized === "1") return 1;
  if (normalized === "monthly" || normalized === "3") return 3;
  return null;
}

function nextPublicRecurringDate() {
  const now = new Date();
  const day = now.getUTCDay();
  const daysUntilSunday = (7 - day) % 7 || 7;
  const next = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  next.setUTCDate(next.getUTCDate() + daysUntilSunday);
  return next.toISOString().slice(0, 10);
}

const SHOP_ORDER_REF_ALPHABET = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
function makeShopOrderRef() {
  let out = "";
  for (let i = 0; i < 6; i += 1) {
    out += SHOP_ORDER_REF_ALPHABET[crypto.randomInt(SHOP_ORDER_REF_ALPHABET.length)];
  }
  return out;
}

function shopPaxiFee(size) {
  const large = Number(process.env.SHOP_PAXI_FEE_LARGE || 109.95);
  const standard = Number(process.env.SHOP_PAXI_FEE_STANDARD || 59.95);
  return String(size || "").toUpperCase() === "LARGE" ? large : standard;
}

router.get("/give/shop-context", async (req, res) => {
  try {
    const joinCode = normalize(req.query?.joinCode).toUpperCase();
    if (!joinCode) return res.status(400).json({ error: "joinCode is required" });
    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({ error: "Church not found" });
    const items = await db.manyOrNone(
      `
      select
        i.id, i.fund_id as "fundId", i.name, i.description, i.photo_url as "photoUrl",
        i.photo_urls as "photoUrls",
        i.price, 'BAKED' as "feeBearer", i.variants, i.fulfilment, i.collect_note as "collectNote",
        i.impact_note as "impactNote",
        f.name as "fundName", f.code as "fundCode",
        (select count(*)::int from project_orders o
          where o.item_id = i.id and o.status not in ('PENDING_PAYMENT','CANCELLED','REFUNDED')) as "soldCount"
      from project_items i
      join funds f on f.id = i.fund_id and f.church_id = i.church_id and coalesce(f.active, true) = true
      where i.church_id = $1
        and i.status = 'ACTIVE'
      order by i.sort_order asc, i.created_at asc
      `,
      [church.id]
    );
    const pricing = await readFeeConfigForChurch(church.id);
    return res.json({
      church: { name: church.name, joinCode },
      pricing,
      items: items.map((row) => {
        const price = Number(row.price || 0);
        return {
          ...row,
          price,
          customerPrice: toCurrencyNumber(price + platformFeeFor(price, pricing)),
          paxiFee: shopPaxiFee(),
        };
      }),
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.json({ church: null, items: [] });
    console.error("[public/give/shop-context]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/give/shop-orders", async (req, res) => {
  try {
    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const itemId = normalize(req.body?.itemId);
    const variantKey = normalize(req.body?.variantKey);
    const quantity = Math.min(Math.max(Number(req.body?.quantity || 1), 1), 20);
    const deliveryMethod = ["COLLECT", "PAXI", "COURIER"].includes(String(req.body?.deliveryMethod || "").toUpperCase())
      ? String(req.body.deliveryMethod).toUpperCase()
      : "COLLECT";
    const deliveryDestination = normalize(req.body?.deliveryDestination).slice(0, 200);
    let buyerName = normalize(req.body?.buyerName).slice(0, 120);
    let buyerPhone = normalize(req.body?.buyerPhone).slice(0, 30);
    let buyerEmail = validateEmail(req.body?.buyerEmail);
    if (!joinCode || !itemId || !isUuid(itemId)) {
      return res.status(400).json({ error: "joinCode and itemId are required" });
    }
    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({ error: "Church not found" });

    // Member handoff: same token as giving — identity comes from the member record.
    let handoffMemberId = null;
    const handoffPayload = verifyGivingHandoffToken(req.body?.handoffToken);
    if (handoffPayload?.memberId) {
      const member = await db.oneOrNone(
        `select id, church_id as "churchId", full_name as "fullName", email, phone from members where id = $1`,
        [handoffPayload.memberId]
      );
      if (member) {
        buyerName = normalize(member.fullName) || buyerName;
        buyerPhone = normalize(member.phone) || buyerPhone;
        buyerEmail = validateEmail(member.email) || buyerEmail;
        if (member.churchId === church.id) handoffMemberId = member.id;
      }
    }
    if (!buyerName || (!buyerPhone && !buyerEmail)) {
      return res.status(400).json({ error: "buyerName and a phone or email are required" });
    }
    if (deliveryMethod !== "COLLECT" && !deliveryDestination) {
      return res.status(400).json({ error: "deliveryDestination is required for delivery orders" });
    }

    const item = await db.oneOrNone(
      `
      select i.*, i.fund_id as "fundId", f.name as "fundName"
      from project_items i
      join funds f on f.id = i.fund_id and f.church_id = i.church_id and coalesce(f.active, true) = true
      where i.id = $1
        and i.church_id = $2
        and i.status = 'ACTIVE'
      `,
      [itemId, church.id]
    );
    if (!item) return res.status(404).json({ error: "Item not found" });
    const variants = Array.isArray(item.variants) ? item.variants : [];
    const variant = variants.length ? variants.find((v) => String(v?.key || "") === variantKey) : null;
    if (variants.length && !variant) return res.status(400).json({ error: "Pick a size/variant" });
    if (variant && variant.stock !== null && typeof variant.stock !== "undefined" && Number(variant.stock) < quantity) {
      return res.status(409).json({ error: "That size is sold out" });
    }
    const fulfilment = Array.isArray(item.fulfilment) ? item.fulfilment : ["COLLECT"];
    if (!fulfilment.includes(deliveryMethod)) {
      return res.status(400).json({ error: "That delivery option is not available for this item" });
    }

    const fund = await db.oneOrNone(`select id, name from funds where id = $1 and church_id = $2`, [item.fundId, church.id]);
    if (!fund) return res.status(409).json({ error: "This shop item cannot take payments yet" });

    const unitPrice = toCurrencyNumber(item.price);
    const itemsTotal = toCurrencyNumber(unitPrice * quantity);
    const deliveryFee = deliveryMethod === "PAXI" ? shopPaxiFee(req.body?.paxiSize) : 0;
    const totalDue = toCurrencyNumber(itemsTotal + deliveryFee);

    // The church enters the product amount it wants to charge before Churpay's fee.
    // The customer sees and pays one final fee-inclusive amount.
    const pricing = await buildFeeBreakdown(totalDue, church.id);

    const orderRef = makeShopOrderRef();
    const order = await db.one(
      `
      insert into project_orders (
        church_id, project_id, item_id, order_ref, buyer_name, buyer_phone, buyer_email, member_id,
        variant_key, quantity, unit_price, items_total, delivery_method, delivery_fee,
        delivery_destination, total_due, fund_id, status
      ) values ($1,$2,$3,$4,$5,nullif($6,''),nullif($7,''),$8,$9,$10,$11,$12,$13,$14,nullif($15,''),$16,$17,'PENDING_PAYMENT')
      returning id, order_ref as "orderRef"
      `,
      [
        church.id, item.project_id, item.id, orderRef, buyerName, buyerPhone, buyerEmail || "",
        handoffMemberId, variant ? variantKey : null, quantity, unitPrice, itemsTotal,
        deliveryMethod, deliveryFee, deliveryDestination, pricing.amountGross, fund.id,
      ]
    );

    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${church.name} - ${item.name}`);
    const checkoutProvider = await PaymentGatewayFactory.resolveProvider(church.id);
    const intent = await db.one(
      `
      insert into payment_intents (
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
        $4,$5,$6,$17,
        'web',$16,null,$7,$8,
        $9,$10,$11,$12,$13,$14,
        'PROJECT_SHOP_SALE',$7,$15::jsonb,
        now(),now()
      ) returning id
      `,
      [
        church.id, fund.id, pricing.amount,
        buyerName, buyerPhone || null, buyerEmail || null,
        mPaymentId, itemName,
        pricing.platformFeeAmount, pricing.platformFeePct, pricing.platformFeeFixed,
        pricing.amountGross, pricing.superadminCutAmount, pricing.superadminCutPct,
        JSON.stringify({
          source: "PROJECT_SHOP_SALE",
          shopOrderId: order.id,
          orderRef: order.orderRef,
          fundId: fund.id,
          itemId: item.id,
          variantKey: variant ? variantKey : null,
          quantity,
          deliveryMethod,
          deliveryFee,
          handoffMemberId,
        }),
        checkoutProvider,
        handoffMemberId ? "member" : "visitor",
      ]
    );

    await db.none(`update project_orders set payment_intent_id = $2, updated_at = now() where id = $1`, [order.id, intent.id]);

    const callbacks = getPaymentCallbackUrls(intent.id, mPaymentId, checkoutProvider);
    const checkoutResult = await createCheckoutWithGateway(church.id, {
      amount: pricing.amountGross,
      currency: "ZAR",
      source: "PROJECT_SHOP_SALE",
      platformFeeAmount: pricing.platformFeeAmount,
      metadata: {
        paymentIntentId: intent.id,
        shopOrderId: order.id,
        orderRef: order.orderRef,
        churchId: church.id,
        churchName: church.name,
        joinCode,
      },
      providerIntentRef: mPaymentId,
      itemName,
      churchName: church.name,
      fundName: fund.name,
      returnUrl: callbacks.returnUrl,
      cancelUrl: callbacks.cancelUrl,
      notifyUrl: callbacks.notifyUrl,
      reference1: church.id,
      reference2: fund.id,
      payerName: buyerName.split(/\s+/).filter(Boolean)[0] || "Guest",
      payerEmail: buyerEmail || undefined,
    });

    return res.status(201).json({
      orderRef: order.orderRef,
      trackingUrl: `https://churpay.com/o/${order.orderRef}?c=${encodeURIComponent(joinCode)}`,
      totals: { itemsTotal, deliveryFee, totalCharged: pricing.amountGross },
      checkoutUrl: checkoutResult?.checkoutUrl || checkoutResult?.authorizationUrl || null,
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Project shop is not available yet. Run migrations and retry.", code: "PROJECT_SHOP_NOT_READY" });
    }
    console.error("[public/give/shop-orders]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/orders/:orderRef", async (req, res) => {
  try {
    const orderRef = normalize(req.params?.orderRef).toUpperCase();
    const joinCode = normalize(req.query?.c).toUpperCase();
    if (!orderRef || !joinCode) return res.status(400).json({ error: "Order reference and church code are required" });
    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({ error: "Order not found" });
    const order = await db.oneOrNone(
      `
      select
        o.order_ref as "orderRef", o.status, o.quantity, o.variant_key as "variantKey",
        o.items_total as "itemsTotal", o.delivery_fee as "deliveryFee", o.total_due as "totalDue",
        o.delivery_method as "deliveryMethod", o.delivery_destination as "deliveryDestination",
        o.tracking_code as "trackingCode",
        o.created_at as "paidAtApprox", o.ready_at as "readyAt", o.shipped_at as "shippedAt",
        o.fulfilled_at as "fulfilledAt",
        split_part(o.buyer_name, ' ', 1) as "buyerFirstName",
        i.name as "itemName", i.collect_note as "collectNote",
        f.name as "fundName"
      from project_orders o
      join project_items i on i.id = o.item_id
      join funds f on f.id = o.fund_id and f.church_id = o.church_id
      where o.church_id = $1 and o.order_ref = $2
      `,
      [church.id, orderRef]
    );
    if (!order) return res.status(404).json({ error: "Order not found" });
    return res.json({
      church: { name: church.name },
      order: {
        ...order,
        itemsTotal: Number(order.itemsTotal || 0),
        deliveryFee: Number(order.deliveryFee || 0),
        totalDue: Number(order.totalDue || 0),
      },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Order not found" });
    console.error("[public/orders]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// Read-only quote used immediately before approving hosted giving.
router.get("/give/pricing-preview", async (req, res) => {
  try {
    const joinCode = normalize(req.query?.joinCode).toUpperCase();
    const amount = parseAmount(req.query?.amount);
    if (!joinCode || !amount) return res.status(400).json({error:"A church and valid amount are required."});
    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({error:"Church not found."});
    const cover = req.query?.method !== "cash" && wantsCardFeeCover(req.query?.coverCardFee) ? await cardFeeCoverForChurch(amount, church.id) : 0;
    const pricing = req.query?.method === "cash" ? buildCashFeeBreakdown(amount) : await buildFeeBreakdown(cover ? amount + cover : amount, church.id);
    res.set("Cache-Control", "no-store");
    return res.json({data:{donationAmount:pricing.amount,churpayFee:pricing.platformFeeAmount,totalCharged:pricing.amountGross,coverCardFee:cover,intendedAmount:amount,billingDate:nextPublicRecurringDate()}});
  } catch (err) {
    console.error("[public/give/pricing-preview]", err?.message);
    return res.status(503).json({error:"Could not confirm the total. Please try again."});
  }
});

function publicGivingQuoteChanged(body, pricing) {
  if (body?.expectedTotal == null) return false; // Older app clients do not send a quote.
  const expected = Number(body.expectedTotal);
  return !Number.isFinite(expected) || Math.round(expected * 100) !== Math.round(pricing.amountGross * 100);
}

router.post("/give/payment-intents", async (req, res) => {
  try {
    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const fundCode = normalize(req.body?.fundCode).toLowerCase();
    const fundId = normalize(req.body?.fundId);
    const paymentMethod = req.body?.paymentMethod || req.body?.method || null;
    const wantsSaveCard = ["1", "true", "yes", "on"].includes(String(req.body?.saveCard || "").toLowerCase()) || req.body?.saveCard === true;
    const wantsUseSavedCard =
      ["1", "true", "yes", "on"].includes(String(req.body?.useSavedCard || "").toLowerCase()) ||
      req.body?.useSavedCard === true;
    const savedPaymentMethodId = normalize(req.body?.savedPaymentMethodId || req.body?.paymentMethodId);
    const anonymous = ["1", "true", "yes", "on"].includes(String(req.body?.anonymous || "").toLowerCase());
    if (wantsSaveCard && wantsUseSavedCard) {
      return res.status(400).json({ error: "Choose either a saved card or save a new card, not both." });
    }
    let payerName = anonymous ? "Anonymous donor" : normalize(req.body?.payerName);
    let payerPhone = anonymous ? "anonymous" : normalize(req.body?.payerPhone);
    let payerEmail = anonymous ? "" : validateEmail(req.body?.payerEmail);

    // App → web handoff: a valid token means an authenticated app member started this
    // gift. Their record supplies identity so the gift links to their statements/18A,
    // regardless of what was typed in the form.
    const handoffMember = anonymous ? null : await loadGivingHandoffMember(req.body?.handoffToken);
    if (handoffMember) {
      payerName = normalize(handoffMember.fullName) || payerName;
      payerPhone = normalize(handoffMember.phone) || payerPhone || "app-member";
      payerEmail = validateEmail(handoffMember.email) || payerEmail;
    }
    if ((wantsSaveCard || wantsUseSavedCard) && !handoffMember) {
      return res.status(401).json({ error: "Return to the Churpay app to use or save a card securely." });
    }
    if ((wantsSaveCard || wantsUseSavedCard) && !payerEmail) {
      return res.status(400).json({ error: "Add an email to your Churpay profile to use saved cards." });
    }
    const projectIdInput = normalize(req.body?.projectId);
    const projectSlugInput = normalize(req.body?.projectSlug).toLowerCase();
    const channel = "web";
    const amount = parseAmount(req.body?.amount);

    if (!joinCode || !amount || (!anonymous && (!payerName || !payerPhone))) {
      return res.status(400).json({ error: "joinCode, payerName, payerPhone and amount are required" });
    }
    if (fundId && !isUuid(fundId)) {
      return res.status(400).json({ error: "Invalid fundId" });
    }

    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({ error: "Church not found" });

    // A signed-in Churpay member remains the giver even when the recipient is
    // another church. The recipient church never receives account credentials.
    let linkedMember = handoffMember || null;
    let memberMatchSource = linkedMember ? "handoff" : null;
    if (!anonymous && !linkedMember) {
      linkedMember = await resolveExistingChurchMemberByContact({
        executor: db,
        churchId: church.id,
        payerEmail,
        payerPhone,
      });
      if (linkedMember) {
        memberMatchSource = "contact";
        payerName = normalize(linkedMember.fullName) || payerName;
        payerPhone = normalize(linkedMember.phone) || payerPhone;
        payerEmail = validateEmail(linkedMember.email) || payerEmail;
      }
    }
    const payerType = anonymous ? "anonymous" : linkedMember ? "member" : "visitor";

    await ensureRequiredChurchFunds(church.id);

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

    let project = null;
    try {
      project = await resolvePublicGivingProject({
        churchId: church.id,
        fundId: fund.id,
        projectId: projectIdInput,
        projectSlug: projectSlugInput,
      });
    } catch (err) {
      return res.status(err?.status || 400).json({ error: err.message || "Project is no longer available for giving" });
    }

    const cardFeeCover = wantsCardFeeCover(req.body?.coverCardFee) ? await cardFeeCoverForChurch(amount, church.id) : 0;
    const pricing = await buildFeeBreakdown(cardFeeCover ? amount + cardFeeCover : amount, church.id);
    if (publicGivingQuoteChanged(req.body, pricing)) {
      return res.status(409).json({error:"The fee changed. Review the updated total before continuing.",code:"GIVING_QUOTE_CHANGED"});
    }
    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${church.name} - ${fund.name}`);
    const nameFirst = payerName.split(/\s+/).filter(Boolean)[0] || "Guest";
    const checkoutGateway = await PaymentGatewayFactory.get(church.id);
    const checkoutProvider = String(checkoutGateway?.provider || DEFAULT_PAYMENT_PROVIDER).trim().toLowerCase();
    const checkoutMethod = resolveCheckoutPaymentMethod({
      paymentMethod,
      provider: checkoutProvider,
      forceCard: wantsSaveCard || wantsUseSavedCard,
    });
    let savedMethod = null;
    if (wantsUseSavedCard) {
      if (checkoutProvider !== "paystack") {
        return res.status(400).json({ error: "Saved cards are not available for this church’s payment provider." });
      }
      savedMethod = await resolveGivingHandoffPaymentMethod(handoffMember, savedPaymentMethodId);
      if (!savedMethod) return res.status(404).json({ error: "Saved card was not found for this account." });
    }

    const intent = await db.one(
      `insert into payment_intents (
        church_id, fund_id, amount, currency, status,
        member_name, member_phone,
        payer_name, payer_phone, payer_email, payer_type,
        channel, provider, provider_payment_id, m_payment_id, item_name,
        platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        source, save_card_requested, provider_intent_ref, metadata,
        created_at, updated_at
      ) values (
        $1,$2,$3,'ZAR','PENDING',
        $4,$5,
        $6,$7,$8,$20,
        $9,$19,null,$10,$11,
        $12,$13,$14,$15,$16,$17,
        'PUBLIC_GIVE',$21,$10,$18::jsonb,
        now(),now()
      ) returning *`,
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
          ...(cardFeeCover ? { coverCardFee: cardFeeCover, intendedAmount: amount } : {}),
          churchId: church.id,
          campusId: await publicGiftBranchId(church.id, req.body, linkedMember?.id || null),
          fundId: fund.id,
          joinCode,
          anonymous,
          projectId: project?.id || null,
          projectSlug: project?.slug || null,
          projectTitle: project?.title || null,
          paymentMethod: checkoutMethod.key || null,
          requestedPaymentMethod: checkoutMethod.requested || null,
          checkoutProvider,
          saveCardRequested: wantsSaveCard,
          useSavedCard: wantsUseSavedCard,
          savedPaymentMethodId: savedMethod?.id || savedPaymentMethodId || null,
          handoffMemberId: handoffMember?.id || null,
          linkedMemberId: linkedMember?.id || null,
          memberId: linkedMember?.id || null,
          memberMatchSource,
        }),
        checkoutProvider,
        payerType,
        wantsSaveCard,
      ]
    );

    const callbacks = getPaymentCallbackUrls(intent.id, mPaymentId, checkoutProvider);

    let checkoutResult = null;
    try {
      if (wantsUseSavedCard && checkoutProvider === "paystack") {
        checkoutResult = await checkoutGateway.chargeAuthorization({
          churchId: church.id,
          intent,
          amount: pricing.amountGross,
          currency: "ZAR",
          source: "PUBLIC_GIVE",
          platformFeeAmount: pricing.platformFeeAmount,
          authorizationCode: savedMethod.authorizationCode,
          payerEmail: savedMethod.authorizationEmail || payerEmail,
          metadata: {
            paymentIntentId: intent.id,
            fundId: fund.id,
            fundName: fund.name,
            churchId: church.id,
            churchName: church.name,
            joinCode,
            projectId: project?.id || undefined,
            projectSlug: project?.slug || undefined,
            projectTitle: project?.title || undefined,
            memberId: linkedMember?.id || undefined,
            useSavedCard: true,
            savedPaymentMethodId: savedMethod.id || savedPaymentMethodId || undefined,
          },
          providerIntentRef: mPaymentId,
          returnUrl: callbacks.returnUrl,
          cancelUrl: callbacks.cancelUrl,
        });
        if (savedMethod?.id && savedMethod.id !== "legacy") {
          await db.none(
            "update member_payment_methods set last_used_at=now(), updated_at=now() where id=$1 and member_id=$2",
            [savedMethod.id, handoffMember.id]
          ).catch(() => null);
        }
        if (!checkoutResult?.checkoutUrl && checkoutResult?.event) {
          await applyPaymentEvent(checkoutResult.event);
        }
      } else {
        checkoutResult = await createCheckoutWithGateway(church.id, {
          amount: pricing.amountGross,
          currency: "ZAR",
          source: "PUBLIC_GIVE",
          platformFeeAmount: pricing.platformFeeAmount,
          channels: wantsSaveCard ? ["card"] : checkoutMethod.channels,
          metadata: {
            paymentIntentId: intent.id,
            fundId: fund.id,
            fundName: fund.name,
            churchId: church.id,
            churchName: church.name,
            joinCode,
            projectId: project?.id || undefined,
            projectSlug: project?.slug || undefined,
            projectTitle: project?.title || undefined,
            paymentMethod: checkoutMethod.key || undefined,
            requestedPaymentMethod: checkoutMethod.requested || undefined,
            memberId: linkedMember?.id || undefined,
            saveCardRequested: wantsSaveCard,
          },
          providerIntentRef: mPaymentId,
          itemName,
          churchName: church.name,
          fundName: fund.name,
          returnUrl: callbacks.returnUrl,
          cancelUrl: callbacks.cancelUrl,
          notifyUrl: callbacks.notifyUrl,
          reference1: church.id,
          reference2: fund.id,
          payerName: anonymous ? "Anonymous" : nameFirst,
          payerEmail: payerEmail || undefined,
          subscriptionType: wantsSaveCard ? 2 : undefined,
        });
      }
    } catch (err) {
      if (err?.code === "PAYFAST_NOT_CONNECTED" || err?.code === "PAYSTACK_NOT_CONNECTED") {
        // the owner's alert names the church instead of "Answered 503 without logging why" (2026-10-26: a giver on Raise Tabernacle, paused)
        console.error(`[give] a gift could not start: Paystack is not connected for ${church.name} (paused, or never connected)`);
        return res.status(503).json({
          error: err?.paused ? err.message : "Payments are not activated for this church. Ask your church admin to connect Paystack.",
          code: "PAYSTACK_NOT_CONNECTED",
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
        pricing: {
          donationAmount: pricing.amount,
          churpayFee: pricing.platformFeeAmount,
          totalCharged: pricing.amountGross,
          feeRate: pricing.platformFeePct,
          feeFixed: pricing.platformFeeFixed,
          tierCode: pricing.platformFeeTierCode,
          tierLabel: pricing.platformFeeTierLabel,
        },
        currency: "ZAR",
        church: { id: church.id, name: church.name, joinCode: church.joinCode },
        fund: { id: fund.id, code: fund.code, name: fund.name },
        completed: wantsUseSavedCard && !checkoutUrl,
      },
      meta: {
        // Do not expose whether typed contact details matched a member account.
        payerType: anonymous ? "anonymous" : "visitor",
        provider: checkoutResult.provider || DEFAULT_PAYMENT_PROVIDER,
        paymentMethod: checkoutMethod.key || null,
        mode: checkoutResult.mode || null,
        credentialSource: checkoutResult.credentialSource || "unknown",
        memberLinked: Boolean(handoffMember),
        usedSavedCard: wantsUseSavedCard,
      },
    });
  } catch (err) {
    if (Number(err?.statusCode || 0) >= 400 && Number(err?.statusCode || 0) < 600) {
      return res.status(Number(err.statusCode)).json({
        error: err?.message || "Payment could not be started.",
        code: err?.code || "PUBLIC_GIVE_PAYMENT_INVALID",
      });
    }
    console.error("[public/give/payment-intents]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to start payment" });
  }
});

router.post("/give/recurring-givings", async (req, res) => {
  try {
    const member = await loadGivingHandoffMember(req.body?.handoffToken);
    if (!member) {
      return res.status(401).json({ error: "Your secure giving session expired. Return to the Churpay app and try again." });
    }
    if (!member.email) {
      return res.status(400).json({ error: "Add an email to your Churpay profile before setting up recurring giving." });
    }

    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const fundId = normalize(req.body?.fundId);
    const amount = parseAmount(req.body?.amount);
    const frequency = parsePublicRecurringFrequency(req.body?.frequency);
    const billingDate = parseIsoDate(req.body?.billingDate) || nextPublicRecurringDate();
    const savedPaymentMethodId = normalize(req.body?.savedPaymentMethodId || req.body?.paymentMethodId);
    const useSavedCard =
      ["1", "true", "yes", "on"].includes(String(req.body?.useSavedCard || "").toLowerCase()) ||
      req.body?.useSavedCard === true;

    if (!joinCode) return res.status(400).json({ error: "joinCode is required" });
    if (!fundId || !isUuid(fundId)) return res.status(400).json({ error: "Valid fundId is required" });
    if (!amount) return res.status(400).json({ error: "Invalid amount" });
    if (!frequency) return res.status(400).json({ error: "Choose weekly or monthly recurring giving." });

    const church = await resolvePublicGivingChurchByJoinCode(joinCode);
    if (!church) return res.status(404).json({ error: "Church not found" });
    if (!(await ensureChurchAcceptsGiving(church.id, res))) return;

    const platformFee = await resolveChurchPlatformFeeConfig(db, church.id);
    if (!platformTierSupportsAdvancedFinance(platformFee?.tierCode)) {
      return res.status(403).json({
        error: "Recurring giving is available when the receiving church is on Growth or Church+.",
        code: "ADVANCED_FINANCE_TIER_REQUIRED",
      });
    }

    const fund = await db.oneOrNone(
      `
      select id, code, name, coalesce(active, true) as active
      from funds
      where id=$1 and church_id=$2
      limit 1
      `,
      [fundId, church.id]
    );
    if (!fund || !fund.active) return res.status(404).json({ error: "Fund not found" });

    const checkoutGateway = await PaymentGatewayFactory.get(church.id);
    const checkoutProvider = String(checkoutGateway?.provider || DEFAULT_PAYMENT_PROVIDER).trim().toLowerCase();
    if (checkoutProvider !== "paystack") {
      return res.status(400).json({ error: "Recurring giving is not available for this church’s payment provider." });
    }

    let savedMethod = null;
    if (useSavedCard) {
      savedMethod = await resolveGivingHandoffPaymentMethod(member, savedPaymentMethodId);
      if (!savedMethod) return res.status(404).json({ error: "Saved card was not found for this account." });
    }

    const pricing = await buildFeeBreakdown(amount, church.id);
    if (publicGivingQuoteChanged(req.body, pricing)) {
      return res.status(409).json({error:"The fee changed. Review the updated total before continuing.",code:"GIVING_QUOTE_CHANGED"});
    }
    const mPaymentId = makeMpaymentId();
    const itemName = sanitizeItemName(`${church.name} - ${fund.name} (Recurring)`);
    const created = await db.tx(async (t) => {
      const recurring = await t.one(
        `
        insert into recurring_givings (
          member_id, church_id, fund_id, provider, status,
          frequency, cycles, cycles_completed, billing_date,
          donation_amount, platform_fee_amount, gross_amount,
          currency, setup_m_payment_id, notes, created_at, updated_at
        ) values (
          $1,$2,$3,$4,'PENDING_SETUP',
          $5,0,0,$6,
          $7,$8,$9,
          'ZAR',$10,$11,now(),now()
        ) returning
          id, member_id as "memberId", church_id as "churchId", fund_id as "fundId",
          provider, status, frequency, cycles, cycles_completed as "cyclesCompleted",
          billing_date as "billingDate", donation_amount as "donationAmount",
          platform_fee_amount as "platformFeeAmount", gross_amount as "grossAmount",
          currency, setup_m_payment_id as "setupMPaymentId",
          next_billing_date as "nextBillingDate", created_at as "createdAt"
        `,
        [
          member.id,
          church.id,
          fund.id,
          checkoutProvider,
          frequency,
          billingDate,
          pricing.amount,
          pricing.platformFeeAmount,
          pricing.amountGross,
          mPaymentId,
          normalize(req.body?.notes).slice(0, 500) || null,
        ]
      );

      const metadata = {
        source: "RECURRING",
        memberId: member.id,
        homeChurchId: member.churchId,
        churchId: church.id,
        fundId: fund.id,
        recurringGivingId: recurring.id,
        billingDate,
        useSavedCard,
        savedPaymentMethodId: savedMethod?.id || savedPaymentMethodId || null,
      };
      const intent = await t.one(
        `
        insert into payment_intents (
          church_id, fund_id, amount, currency, status,
          member_name, member_phone, payer_name, payer_phone, payer_email, payer_type,
          channel, provider, m_payment_id, item_name,
          platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross,
          superadmin_cut_amount, superadmin_cut_pct,
          source, recurring_giving_id, recurring_cycle_no, service_date,
          provider_intent_ref, metadata, save_card_requested, created_at, updated_at
        ) values (
          $1,$2,$3,'ZAR','PENDING',
          $4,$5,$4,$5,$6,'member',
          'ios_hosted',$7,$8,$9,
          $10,$11,$12,$13,
          $14,$15,
          'RECURRING',$16,1,$17,
          $8,$18::jsonb,true,now(),now()
        ) returning *
        `,
        [
          church.id,
          fund.id,
          pricing.amount,
          member.fullName || "",
          member.phone || "",
          member.email,
          checkoutProvider,
          mPaymentId,
          itemName,
          pricing.platformFeeAmount,
          pricing.platformFeePct,
          pricing.platformFeeFixed,
          pricing.amountGross,
          pricing.superadminCutAmount,
          pricing.superadminCutPct,
          recurring.id,
          billingDate,
          JSON.stringify(metadata),
        ]
      );

      await t.none(
        "update recurring_givings set setup_payment_intent_id=$2, updated_at=now() where id=$1",
        [recurring.id, intent.id]
      );
      return { recurring, intent };
    });

    const callbacks = getPaymentCallbackUrls(created.intent.id, mPaymentId, checkoutProvider);
    let checkoutResult = null;
    if (useSavedCard) {
      checkoutResult = await checkoutGateway.chargeAuthorization({
        churchId: church.id,
        intent: created.intent,
        amount: pricing.amountGross,
        currency: "ZAR",
        source: "RECURRING",
        platformFeeAmount: pricing.platformFeeAmount,
        authorizationCode: savedMethod.authorizationCode,
        payerEmail: savedMethod.authorizationEmail || member.email,
        metadata: {
          paymentIntentId: created.intent.id,
          recurringGivingId: created.recurring.id,
          memberId: member.id,
          fundId: fund.id,
          churchId: church.id,
          useSavedCard: true,
          savedPaymentMethodId: savedMethod.id || savedPaymentMethodId || undefined,
        },
        providerIntentRef: mPaymentId,
        returnUrl: callbacks.returnUrl,
        cancelUrl: callbacks.cancelUrl,
      });
      if (savedMethod?.id && savedMethod.id !== "legacy") {
        await db.none(
          "update member_payment_methods set last_used_at=now(), updated_at=now() where id=$1 and member_id=$2",
          [savedMethod.id, member.id]
        ).catch(() => null);
      }
      if (!checkoutResult?.checkoutUrl && checkoutResult?.event) {
        await applyPaymentEvent(checkoutResult.event);
      }
    } else {
      checkoutResult = await createCheckoutWithGateway(church.id, {
        amount: pricing.amountGross,
        currency: "ZAR",
        source: "RECURRING",
        platformFeeAmount: pricing.platformFeeAmount,
        channels: ["card"],
        metadata: {
          paymentIntentId: created.intent.id,
          recurringGivingId: created.recurring.id,
          memberId: member.id,
          homeChurchId: member.churchId,
          fundId: fund.id,
          churchId: church.id,
        },
        providerIntentRef: mPaymentId,
        itemName,
        churchName: church.name,
        fundName: fund.name,
        returnUrl: callbacks.returnUrl,
        cancelUrl: callbacks.cancelUrl,
        notifyUrl: callbacks.notifyUrl,
        reference1: church.id,
        reference2: fund.id,
        reference3: created.recurring.id,
        payerName: member.fullName || undefined,
        payerEmail: member.email,
        subscriptionType: 1,
        billingDate,
        recurringAmount: pricing.amountGross,
        frequency,
        cycles: 0,
      });
    }

    return res.status(201).json({
      data: {
        recurringGiving: created.recurring,
        setupPaymentIntentId: created.intent.id,
        mPaymentId,
        checkoutUrl: checkoutResult?.checkoutUrl || null,
        completed: useSavedCard && !checkoutResult?.checkoutUrl,
        pricing: {
          donationAmount: pricing.amount,
          churpayFee: pricing.platformFeeAmount,
          totalCharged: pricing.amountGross,
        },
        church: { id: church.id, name: church.name, joinCode: church.joinCode },
        fund: { id: fund.id, code: fund.code, name: fund.name },
      },
      meta: {
        provider: checkoutResult?.provider || checkoutProvider,
        mode: checkoutResult?.mode || null,
        memberLinked: true,
        homeChurchId: member.churchId,
        usedSavedCard: useSavedCard,
      },
    });
  } catch (err) {
    if (Number(err?.statusCode || 0) >= 400 && Number(err?.statusCode || 0) < 600) {
      return res.status(Number(err.statusCode)).json({
        error: err?.message || "Recurring giving could not be started.",
        code: err?.code || "PUBLIC_RECURRING_GIVING_INVALID",
      });
    }
    console.error("[public/give/recurring-givings]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Failed to start recurring giving" });
  }
});

// Public cash records (no processor): a giver records cash for admin confirmation.
router.post("/give/cash-givings", async (req, res) => {
  try {
    const joinCode = normalize(req.body?.joinCode).toUpperCase();
    const fundCode = normalize(req.body?.fundCode).toLowerCase();
    const fundId = normalize(req.body?.fundId);
    let payerName = normalize(req.body?.payerName);
    let payerPhone = normalizePhone(req.body?.payerPhone);
    let payerEmail = validateEmail(req.body?.payerEmail);
    const projectIdInput = normalize(req.body?.projectId);
    const projectSlugInput = normalize(req.body?.projectSlug).toLowerCase();
    const notes = normalize(req.body?.notes).slice(0, 500);
    const channel = "web";
    const amount = cleanCashAmount(req.body?.amount);
    const serviceDate = parseIsoDate(req.body?.serviceDate) || currentOrNextSundayIsoDate();

    if (!joinCode || !payerName || !payerPhone || !amount) {
      return res.status(400).json({ error: "joinCode, payerName, payerPhone and amount are required" });
    }
    if (fundId && !isUuid(fundId)) {
      return res.status(400).json({ error: "Invalid fundId" });
    }

    const church = await db.oneOrNone(
      `select id, name, join_code as "joinCode"
       from churches
       where upper(join_code)=upper($1)`,
      [joinCode]
    );
    if (!church) return res.status(404).json({ error: "Church not found" });

    const linkedMember = await resolveExistingChurchMemberByContact({
      executor: db,
      churchId: church.id,
      payerEmail,
      payerPhone,
    });
    if (linkedMember) {
      payerName = normalize(linkedMember.fullName) || payerName;
      payerPhone = normalizePhone(linkedMember.phone) || payerPhone;
      payerEmail = validateEmail(linkedMember.email) || payerEmail;
    }
    const payerType = linkedMember ? "member" : "visitor";

    await ensureRequiredChurchFunds(church.id);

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

    let project = null;
    try {
      project = await resolvePublicGivingProject({
        churchId: church.id,
        fundId: fund.id,
        projectId: projectIdInput,
        projectSlug: projectSlugInput,
      });
    } catch (err) {
      return res.status(err?.status || 400).json({ error: err.message || "Project is no longer available for giving" });
    }

    const tap = await claimCashGiftTap(db, ["web", payerPhone, church.id, fundId || fundCode, projectIdInput || projectSlugInput, amount, serviceDate]);
    if (!tap.first) return answerRepeatedCashTap(db, res, tap);
    const pricing = buildCashFeeBreakdown(amount);
    if (publicGivingQuoteChanged(req.body, pricing)) {
      return res.status(409).json({error:"The fee changed. Review the updated total before continuing.",code:"GIVING_QUOTE_CHANGED"});
    }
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
        service_date, notes, cash_verified_by_admin, metadata,
        created_at, updated_at
      ) values (
        $1,$2,$3,'ZAR','PREPARED',
        $4,$5,
        $6,$7,$8,$21,
        $9,'cash',null,$10,$11,
        $12,$13,$14,$15,$16,$17,
        'CASH',
        $18,$19,false,$20::jsonb,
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
        JSON.stringify({
          campusId: await publicGiftBranchId(church.id, req.body, null),
          source: "CASH",
          churchId: church.id,
          fundId: fund.id,
          joinCode,
          projectId: project?.id || null,
          projectSlug: project?.slug || null,
          projectTitle: project?.title || null,
          linkedMemberId: linkedMember?.id || null,
          memberId: linkedMember?.id || null,
          memberMatchSource: linkedMember ? "contact" : null,
        }),
        payerType,
      ]
    );

    await tap.done(intent.id);
    const txRow = await db.one(
      `
      insert into transactions (
        church_id, fund_id, payment_intent_id,
        amount, platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
        payer_name, payer_phone, payer_email, payer_type,
        reference, channel, provider, provider_payment_id, project_id, created_at
      ) values (
        $1,$2,$3,
        $4,$5,$6,$7,$8,$9,$10,
        $11,$12,$13,$17,
        $14,$15,'cash',null,$16,now()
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
        project?.id || null,
        payerType,
      ]
    );

    if (!linkedMember) {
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
            payerType,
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
        project: project ? { id: project.id, slug: project.slug, title: project.title } : null,
        createdAt: txRow.created_at,
      },
      meta: {
        // Keep public responses neutral to avoid member-account enumeration.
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
