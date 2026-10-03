import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { normalizeSubscriptionAuditActorId } from "./subscription-audit-policy.js";
import { resolveChurchTrialEndAt } from "./subscription-trial-policy.js";

export const CHURCH_SUBSCRIPTION_STATUSES = new Set(["TRIALING", "ACTIVE", "PAST_DUE", "GRACE", "SUSPENDED", "CANCELED"]);
export const CHURCH_SUBSCRIPTION_ACCESS_LEVELS = new Set(["FULL", "LIMITED", "LOCKED"]);
export const CHURCH_SUBSCRIPTION_BANNERS = new Set(["trial_ending", "payment_failed", "grace_ending", "locked"]);
export const CHURCH_SUBSCRIPTION_PLAN_CODES = new Set([
  "GROWTH_MONTHLY",
  "GROWTH_ANNUAL",
  "CHURCH_PLUS_MONTHLY",
  "CHURCH_PLUS_ANNUAL",
]);

export const DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE = "GROWTH_MONTHLY";
export const DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER = "paystack";
export const DEFAULT_CHURCH_SUBSCRIPTION_TRIAL_DAYS = 14;
export const DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS = 30;
export const TRIAL_ENDING_BANNER_DAYS = 3;
export const GRACE_ENDING_BANNER_DAYS = 2;
export const DEFAULT_SUBSCRIPTION_EMAIL_NOTICE_DAYS = 2;

const PLAN_CONFIG = Object.freeze({
  GROWTH_MONTHLY: Object.freeze({
    code: "GROWTH_MONTHLY",
    legacyPlan: "churpay_growth_monthly_499",
    priceCents: 49900,
    currency: "ZAR",
    interval: "month",
    recurringFrequency: 3,
  }),
  GROWTH_ANNUAL: Object.freeze({
    code: "GROWTH_ANNUAL",
    legacyPlan: "churpay_growth_annual_4999",
    priceCents: 499900,
    currency: "ZAR",
    interval: "year",
    recurringFrequency: 6,
  }),
  CHURCH_PLUS_MONTHLY: Object.freeze({
    code: "CHURCH_PLUS_MONTHLY",
    legacyPlan: "churpay_church_plus_monthly_1499",
    priceCents: 149900,
    currency: "ZAR",
    interval: "month",
    recurringFrequency: 3,
  }),
  CHURCH_PLUS_ANNUAL: Object.freeze({
    code: "CHURCH_PLUS_ANNUAL",
    legacyPlan: "churpay_church_plus_annual_14999",
    priceCents: 1499900,
    currency: "ZAR",
    interval: "year",
    recurringFrequency: 6,
  }),
});

function subscriptionPlanLabel(planCode) {
  const code = normalizeChurchSubscriptionPlanCode(planCode);
  if (code === "GROWTH_ANNUAL") return "Growth Annual";
  if (code === "CHURCH_PLUS_MONTHLY") return "Church+ Monthly";
  if (code === "CHURCH_PLUS_ANNUAL") return "Church+ Annual";
  return "Growth Monthly";
}

function subscriptionProductLabel(planCode) {
  return normalizeChurchSubscriptionPlanCode(planCode).startsWith("CHURCH_PLUS") ? "ChurPay Church+" : "ChurPay Growth";
}

function isMissingSubscriptionTable(err) {
  return err?.code === "42P01" || err?.code === "42703";
}

function isValidDate(value) {
  return value instanceof Date && Number.isFinite(value.getTime());
}

function toDateOrNull(value) {
  if (!value) return null;
  const parsed = value instanceof Date ? value : new Date(String(value));
  if (!Number.isFinite(parsed.getTime())) return null;
  return parsed;
}

function toIsoOrNull(value) {
  const parsed = toDateOrNull(value);
  return parsed ? parsed.toISOString() : null;
}

function addDays(dateValue, days) {
  const parsed = toDateOrNull(dateValue) || new Date();
  const next = new Date(parsed.getTime() + Math.max(0, Number(days) || 0) * 24 * 60 * 60 * 1000);
  return next;
}

function addPlanInterval(dateValue, interval = "month") {
  const base = toDateOrNull(dateValue) || new Date();
  const next = new Date(base.getTime());
  if (String(interval).toLowerCase() === "year") {
    next.setUTCFullYear(next.getUTCFullYear() + 1);
    return next;
  }
  next.setUTCMonth(next.getUTCMonth() + 1);
  return next;
}

function addMonths(dateValue, months) {
  const base = toDateOrNull(dateValue) || new Date();
  const next = new Date(base.getTime());
  next.setUTCMonth(next.getUTCMonth() + Math.max(0, Math.trunc(Number(months) || 0)));
  return next;
}

function normalizePositiveInt(value) {
  const parsed = Math.trunc(Number(value || 0));
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
}

function priceOverrideActive(row, nowValue = new Date()) {
  const priceCents = normalizePositiveInt(row?.priceCents ?? row?.price_cents);
  if (!priceCents) return false;
  const endsAt = toDateOrNull(row?.priceOverrideEndsAt || row?.price_override_ends_at);
  if (!endsAt) return true;
  const now = toDateOrNull(nowValue) || new Date();
  return endsAt.getTime() >= now.getTime();
}

function effectiveSubscriptionPriceCents(row, plan) {
  const overridePrice = normalizePositiveInt(row?.priceCents ?? row?.price_cents);
  if (overridePrice && priceOverrideActive(row)) return overridePrice;
  return Number(plan?.priceCents || 0);
}

function normalizeText(value, maxLen = 320) {
  const text = String(value || "").trim();
  if (!text) return "";
  const safeMax = Math.max(1, Math.trunc(Number(maxLen) || 320));
  return text.slice(0, safeMax);
}

function normalizeEmail(value) {
  const email = normalizeText(value, 320).toLowerCase();
  if (!email) return "";
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ? email : "";
}

function resolvePublicWebBaseUrl() {
  const explicit = normalizeText(process.env.PUBLIC_WEB_BASE_URL || process.env.WEB_BASE_URL || "");
  if (explicit) return explicit.replace(/\/+$/, "");
  return "https://churpay.com";
}

function formatMoneyFromCents(cents, currency = "ZAR") {
  const amount = Number(cents || 0) / 100;
  if (!Number.isFinite(amount)) return "R 0.00";
  if (String(currency || "ZAR").toUpperCase() === "ZAR") {
    return `R ${amount.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  }
  return `${String(currency || "ZAR").toUpperCase()} ${amount.toFixed(2)}`;
}

function formatEmailDateTime(value) {
  const parsed = toDateOrNull(value);
  if (!parsed) return "";
  try {
    return new Intl.DateTimeFormat("en-ZA", {
      dateStyle: "medium",
      timeStyle: "short",
      timeZone: "Africa/Johannesburg",
    }).format(parsed);
  } catch (_err) {
    return parsed.toISOString();
  }
}

function formatEmailDate(value) {
  const parsed = toDateOrNull(value);
  if (!parsed) return "";
  try {
    return new Intl.DateTimeFormat("en-ZA", {
      dateStyle: "medium",
      timeZone: "Africa/Johannesburg",
    }).format(parsed);
  } catch (_err) {
    return parsed.toISOString().slice(0, 10);
  }
}

function subscriptionNoticeDateKey(value) {
  const parsed = toDateOrNull(value);
  if (!parsed) return "";
  return parsed.toISOString().slice(0, 10);
}

function parseNoticeDays(value, fallback = DEFAULT_SUBSCRIPTION_EMAIL_NOTICE_DAYS) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(Math.max(Math.trunc(n), 1), 14);
}

async function buildGrowthSubscriptionConfirmationPayload({
  churchId,
  planCode = null,
  periodEnd = null,
  providerPaymentId = null,
  recipientEmail = null,
  recipientName = null,
  amountCents = null,
  currency = "ZAR",
}) {
  const id = String(churchId || "").trim();
  if (!id) return null;

  const church = await db.oneOrNone("select name from churches where id=$1 limit 1", [id]);
  let to = normalizeEmail(recipientEmail);
  let safeRecipientName = normalizeText(recipientName, 160);
  if (!to) {
    const admin = await db.oneOrNone(
      `
      select email, full_name as "fullName"
      from members
      where church_id = $1
        and lower(role) = 'admin'
        and coalesce(email, '') <> ''
      order by created_at asc
      limit 1
      `,
      [id]
    );
    to = normalizeEmail(admin?.email);
    if (!safeRecipientName) safeRecipientName = normalizeText(admin?.fullName, 160);
  }
  if (!to) return null;

  const plan = churchSubscriptionPlanConfig(planCode);
  const planLabel = subscriptionPlanLabel(plan.code);
  const productLabel = subscriptionProductLabel(plan.code);
  const intervalLabel = plan.interval === "year" ? "year" : "month";
  const billedAmount = formatMoneyFromCents(
    Number.isFinite(Number(amountCents)) ? Number(amountCents) : Number(plan.priceCents || 0),
    currency || plan.currency || "ZAR"
  );
  const periodEndsLabel = formatEmailDateTime(periodEnd);
  const reference = normalizeText(providerPaymentId, 120);
  const message = buildBrandedInfoEmail({
    subject: `${productLabel} subscription confirmed (${planLabel})`,
    recipientName: safeRecipientName || "Church admin",
    headline: `${productLabel.replace("ChurPay ", "")} Subscription Confirmed`,
    intro: `Your ${productLabel} subscription is active for ${normalizeText(church?.name || "your church", 160)}.`,
    statusPill: "SUBSCRIPTION ACTIVE",
    details: [
      ["Plan", planLabel],
      ["Billing", `${billedAmount}/${intervalLabel}`],
      periodEndsLabel ? ["Current period ends", periodEndsLabel] : null,
      reference ? ["Reference", reference] : null,
    ].filter(Boolean),
    notes: ["Need help? Contact support@churpay.com"],
    actionLabel: "Open Admin Portal",
    actionUrl: `${resolvePublicWebBaseUrl()}/admin`,
    webBaseUrl: resolvePublicWebBaseUrl(),
  });
  return {
    to,
    subject: message.subject,
    text: message.text,
    html: message.html,
  };
}

async function buildGrowthSubscriptionTrialEndingPayload({
  churchId,
  churchName = "",
  recipientEmail = null,
  recipientName = null,
  planCode = DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
  trialEndsAt = null,
}) {
  const id = String(churchId || "").trim();
  if (!id) return null;

  let to = normalizeEmail(recipientEmail);
  let safeRecipientName = normalizeText(recipientName, 160);
  if (!to) {
    const admin = await db.oneOrNone(
      `
      select email, full_name as "fullName"
      from members
      where church_id = $1
        and lower(role) = 'admin'
        and coalesce(email, '') <> ''
      order by created_at asc
      limit 1
      `,
      [id]
    );
    to = normalizeEmail(admin?.email);
    if (!safeRecipientName) safeRecipientName = normalizeText(admin?.fullName, 160);
  }
  if (!to) return null;

  const plan = churchSubscriptionPlanConfig(planCode);
  const trialEndsLabel = formatEmailDateTime(trialEndsAt);
  const planLabel = subscriptionPlanLabel(plan.code);
  const productLabel = subscriptionProductLabel(plan.code);
  const message = buildBrandedInfoEmail({
    subject: `Your ${productLabel} trial ends in 2 days`,
    recipientName: safeRecipientName || "Church admin",
    headline: `${productLabel.replace("ChurPay ", "")} Trial Ending Soon`,
    intro: `${normalizeText(churchName || "Your church", 160)} has 2 days left on its ${productLabel} trial.`,
    statusPill: "TRIAL ENDING",
    details: [
      ["Church", normalizeText(churchName || "Your church", 160)],
      ["Plan", planLabel],
      trialEndsLabel ? ["Trial ends", trialEndsLabel] : null,
      ["Next step", `Subscribe before the trial ends to keep ${productLabel.replace("ChurPay ", "")} tools active.`],
    ].filter(Boolean),
    notes: ["No money is deducted while the church is still on trial."],
    actionLabel: "Open Admin Portal",
    actionUrl: `${resolvePublicWebBaseUrl()}/admin`,
    webBaseUrl: resolvePublicWebBaseUrl(),
  });
  return {
    to,
    subject: message.subject,
    text: message.text,
    html: message.html,
  };
}

async function buildGrowthSubscriptionRenewalNoticePayload({
  churchId,
  churchName = "",
  recipientEmail = null,
  recipientName = null,
  planCode = DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
  renewalAt = null,
  amountCents = null,
  currency = "ZAR",
}) {
  const id = String(churchId || "").trim();
  if (!id) return null;

  let to = normalizeEmail(recipientEmail);
  let safeRecipientName = normalizeText(recipientName, 160);
  if (!to) {
    const admin = await db.oneOrNone(
      `
      select email, full_name as "fullName"
      from members
      where church_id = $1
        and lower(role) = 'admin'
        and coalesce(email, '') <> ''
      order by created_at asc
      limit 1
      `,
      [id]
    );
    to = normalizeEmail(admin?.email);
    if (!safeRecipientName) safeRecipientName = normalizeText(admin?.fullName, 160);
  }
  if (!to) return null;

  const plan = churchSubscriptionPlanConfig(planCode);
  const planLabel = subscriptionPlanLabel(plan.code);
  const productLabel = subscriptionProductLabel(plan.code);
  const renewalLabel = formatEmailDateTime(renewalAt);
  const billedAmount = formatMoneyFromCents(
    Number.isFinite(Number(amountCents)) ? Number(amountCents) : Number(plan.priceCents || 0),
    currency || plan.currency || "ZAR"
  );
  const intervalLabel = plan.interval === "year" ? "year" : "month";
  const message = buildBrandedInfoEmail({
    subject: `Your ${productLabel} renewal is coming up`,
    recipientName: safeRecipientName || "Church admin",
    headline: `${productLabel.replace("ChurPay ", "")} Renewal Coming Up`,
    intro: `Your ${productLabel} subscription for ${normalizeText(churchName || "your church", 160)} renews soon.`,
    statusPill: "RENEWAL UPCOMING",
    details: [
      ["Church", normalizeText(churchName || "Your church", 160)],
      ["Plan", planLabel],
      ["Billing", `${billedAmount}/${intervalLabel}`],
      renewalLabel ? ["Renewal date", renewalLabel] : null,
    ].filter(Boolean),
    notes: ["We will attempt the subscription payment on the renewal date. If your billing details changed, update them before then."],
    actionLabel: "Open Admin Portal",
    actionUrl: `${resolvePublicWebBaseUrl()}/admin`,
    webBaseUrl: resolvePublicWebBaseUrl(),
  });
  return {
    to,
    subject: message.subject,
    text: message.text,
    html: message.html,
  };
}

function daysUntil(targetDate, nowDate = new Date()) {
  const target = toDateOrNull(targetDate);
  const now = toDateOrNull(nowDate) || new Date();
  if (!target) return null;
  return Math.ceil((target.getTime() - now.getTime()) / (24 * 60 * 60 * 1000));
}

export function normalizeChurchSubscriptionStatus(raw) {
  const key = String(raw || "")
    .trim()
    .toUpperCase();
  if (CHURCH_SUBSCRIPTION_STATUSES.has(key)) return key;
  return "SUSPENDED";
}

export function normalizeChurchSubscriptionPlanCode(raw) {
  const key = String(raw || "")
    .trim()
    .toUpperCase();
  if (CHURCH_SUBSCRIPTION_PLAN_CODES.has(key)) return key;
  if (key === "CHURPAY_GROWTH_MONTHLY_499" || key === "CHURCH_OPERATIONS_MONTHLY_499") return "GROWTH_MONTHLY";
  if (key === "CHURPAY_GROWTH_ANNUAL_4990" || key === "CHURPAY_GROWTH_ANNUAL_4999") return "GROWTH_ANNUAL";
  if (key === "CHURPAY_CHURCH_PLUS_MONTHLY_1499") return "CHURCH_PLUS_MONTHLY";
  if (key === "CHURPAY_CHURCH_PLUS_ANNUAL_14990" || key === "CHURPAY_CHURCH_PLUS_ANNUAL_14999") return "CHURCH_PLUS_ANNUAL";
  return DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE;
}

export function churchSubscriptionPlanConfig(planCode) {
  return PLAN_CONFIG[normalizeChurchSubscriptionPlanCode(planCode)] || PLAN_CONFIG[DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE];
}

export function computeSubscriptionAccess(subscription, nowValue = new Date()) {
  const now = toDateOrNull(nowValue) || new Date();
  const rawStatus = normalizeChurchSubscriptionStatus(subscription?.status);
  const trialStartsAt = toDateOrNull(subscription?.trialStartsAt || subscription?.trial_starts_at);
  let trialEndsAt = toDateOrNull(subscription?.trialEndsAt || subscription?.trial_ends_at);
  const pastDueAt = toDateOrNull(subscription?.pastDueAt || subscription?.past_due_at);
  let graceEndsAt = toDateOrNull(subscription?.graceEndsAt || subscription?.grace_ends_at);

  if (!trialEndsAt && trialStartsAt) {
    trialEndsAt = addDays(trialStartsAt, DEFAULT_CHURCH_SUBSCRIPTION_TRIAL_DAYS);
  }
  if (!graceEndsAt && pastDueAt) {
    graceEndsAt = addDays(pastDueAt, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS);
  }

  const withinRecoveredGraceWindow =
    rawStatus === "SUSPENDED" && !!pastDueAt && !!graceEndsAt && graceEndsAt.getTime() >= now.getTime();
  const status = withinRecoveredGraceWindow ? "GRACE" : rawStatus;

  let hasAccess = false;
  let reason = "locked";
  let accessLevel = "LOCKED";
  let banner = "locked";

  if (status === "ACTIVE") {
    hasAccess = true;
    reason = "active";
    accessLevel = "FULL";
    banner = null;
  } else if (status === "TRIALING") {
    if (trialEndsAt && trialEndsAt.getTime() >= now.getTime()) {
      hasAccess = true;
      reason = "trialing";
      accessLevel = "FULL";
      const daysLeft = daysUntil(trialEndsAt, now);
      banner = daysLeft !== null && daysLeft <= TRIAL_ENDING_BANNER_DAYS ? "trial_ending" : null;
    } else if (!trialEndsAt) {
      hasAccess = false;
      reason = "trial_window_missing";
      accessLevel = "LOCKED";
      banner = "locked";
    } else {
      hasAccess = false;
      reason = "trial_expired";
      accessLevel = "LOCKED";
      banner = "locked";
    }
  } else if (status === "PAST_DUE") {
    if (graceEndsAt && graceEndsAt.getTime() >= now.getTime()) {
      hasAccess = true;
      reason = "payment_failed";
      accessLevel = "LIMITED";
      const daysLeft = daysUntil(graceEndsAt, now);
      banner = daysLeft !== null && daysLeft <= GRACE_ENDING_BANNER_DAYS ? "grace_ending" : "payment_failed";
    } else if (!graceEndsAt) {
      hasAccess = false;
      reason = "grace_window_missing";
      accessLevel = "LOCKED";
      banner = "locked";
    } else {
      hasAccess = false;
      reason = "grace_expired";
      accessLevel = "LOCKED";
      banner = "locked";
    }
  } else if (status === "GRACE") {
    if (graceEndsAt && graceEndsAt.getTime() >= now.getTime()) {
      hasAccess = true;
      reason = "grace";
      accessLevel = "LIMITED";
      const daysLeft = daysUntil(graceEndsAt, now);
      banner = daysLeft !== null && daysLeft <= GRACE_ENDING_BANNER_DAYS ? "grace_ending" : "payment_failed";
    } else if (!graceEndsAt) {
      hasAccess = false;
      reason = "grace_window_missing";
      accessLevel = "LOCKED";
      banner = "locked";
    } else {
      hasAccess = false;
      reason = "grace_expired";
      accessLevel = "LOCKED";
      banner = "locked";
    }
  } else if (status === "CANCELED") {
    const periodEnd = toDateOrNull(subscription?.currentPeriodEnd || subscription?.current_period_end);
    if (periodEnd && periodEnd.getTime() >= now.getTime()) {
      hasAccess = true;
      reason = "canceled_period_active";
      accessLevel = "FULL";
      banner = null;
    } else {
      hasAccess = false;
      reason = "canceled";
      accessLevel = "LOCKED";
      banner = "locked";
    }
  } else if (status === "SUSPENDED") {
    hasAccess = false;
    reason = "suspended";
    accessLevel = "LOCKED";
    banner = "locked";
  }

  return {
    status,
    hasAccess,
    reason,
    accessLevel: CHURCH_SUBSCRIPTION_ACCESS_LEVELS.has(accessLevel) ? accessLevel : "LOCKED",
    banner: banner && CHURCH_SUBSCRIPTION_BANNERS.has(banner) ? banner : null,
    computedAt: now.toISOString(),
  };
}

function normalizeLegacyStatus(raw) {
  const status = String(raw || "")
    .trim()
    .toUpperCase();
  if (status === "ACTIVE") return "ACTIVE";
  if (status === "PENDING") return "TRIALING";
  if (status === "PAST_DUE") return "PAST_DUE";
  if (status === "CANCELLED") return "CANCELED";
  return "SUSPENDED";
}

function legacyStatusFromCanonical(status) {
  const normalized = normalizeChurchSubscriptionStatus(status);
  if (normalized === "ACTIVE") return "ACTIVE";
  if (normalized === "TRIALING") return "PENDING";
  if (normalized === "PAST_DUE" || normalized === "GRACE") return "PAST_DUE";
  if (normalized === "CANCELED") return "CANCELLED";
  return "INACTIVE";
}

function normalizeLegacySubscriptionRow(row) {
  const planCode = normalizeChurchSubscriptionPlanCode(row?.plan || row?.operations_subscription_plan);
  const plan = churchSubscriptionPlanConfig(planCode);
  const mappedStatus = normalizeLegacyStatus(row?.status || row?.operations_subscription_status);
  const raw = {
    id: null,
    churchId: row?.churchId || row?.church_id || null,
    planCode,
    status: mappedStatus,
    hasAccess: false,
    trialStartsAt: row?.startedAt || row?.operations_subscription_started_at || null,
    trialEndsAt: row?.status === "PENDING" ? row?.currentPeriodEnd || null : row?.operations_subscription_current_period_end || null,
    currentPeriodStart: row?.startedAt || row?.operations_subscription_started_at || null,
    currentPeriodEnd: row?.currentPeriodEnd || row?.operations_subscription_current_period_end || null,
    pastDueAt: row?.pastDueAt || null,
    graceEndsAt: row?.graceEndsAt || null,
    suspendedAt: null,
    canceledAt: row?.cancelledAt || row?.operations_subscription_cancelled_at || null,
    provider: row?.provider || DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
    providerSubscriptionId: row?.providerSubscriptionId || null,
    providerLastPaymentId: row?.providerLastPaymentId || null,
    lastEventAt: row?.updatedAt || row?.last_event_at || null,
    createdAt: row?.requestedAt || row?.operations_subscription_requested_at || null,
    updatedAt: row?.updatedAt || null,
    requestedAt: row?.requestedAt || row?.operations_subscription_requested_at || null,
    note: row?.note || row?.operations_subscription_note || null,
    priceCents: effectiveSubscriptionPriceCents(row, plan),
    currency: String(row?.currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR",
    priceOverrideEndsAt: row?.priceOverrideEndsAt || row?.price_override_ends_at || null,
    priceOverrideCycleLimit: normalizePositiveInt(row?.priceOverrideCycleLimit || row?.price_override_cycle_limit),
    priceOverrideActive: priceOverrideActive(row),
    legacy: true,
  };
  const computed = computeSubscriptionAccess(raw);
  return {
    ...raw,
    hasAccess: computed.hasAccess,
    status: computed.status,
    reason: computed.reason,
    accessLevel: computed.accessLevel,
    banner: computed.banner,
  };
}

export function normalizeChurchSubscriptionRow(row) {
  if (!row || typeof row !== "object") {
    const basePlan = churchSubscriptionPlanConfig(DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE);
    const fallback = {
      id: null,
      churchId: null,
      planCode: basePlan.code,
      status: "SUSPENDED",
      hasAccess: false,
      trialStartsAt: null,
      trialEndsAt: null,
      currentPeriodStart: null,
      currentPeriodEnd: null,
      pastDueAt: null,
      graceEndsAt: null,
      suspendedAt: null,
      canceledAt: null,
      provider: DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
      providerSubscriptionId: null,
      providerLastPaymentId: null,
      lastEventAt: null,
      createdAt: null,
      updatedAt: null,
      requestedAt: null,
      note: null,
      priceCents: basePlan.priceCents,
      currency: basePlan.currency,
      priceOverrideEndsAt: null,
      priceOverrideCycleLimit: null,
      priceOverrideActive: false,
      legacy: false,
    };
    const computed = computeSubscriptionAccess(fallback);
    return {
      ...fallback,
      status: computed.status,
      hasAccess: computed.hasAccess,
      reason: computed.reason,
      accessLevel: computed.accessLevel,
      banner: computed.banner,
    };
  }

  if (Object.prototype.hasOwnProperty.call(row, "operations_subscription_status")) {
    return normalizeLegacySubscriptionRow(row);
  }

  const planCode = normalizeChurchSubscriptionPlanCode(row.planCode || row.plan_code);
  const plan = churchSubscriptionPlanConfig(planCode);
  const normalized = {
    id: row.id || null,
    churchId: row.churchId || row.church_id || null,
    planCode,
    status: normalizeChurchSubscriptionStatus(row.status),
    hasAccess: !!row.hasAccess || !!row.has_access,
    trialStartsAt: row.trialStartsAt || row.trial_starts_at || null,
    trialEndsAt: row.trialEndsAt || row.trial_ends_at || null,
    currentPeriodStart: row.currentPeriodStart || row.current_period_start || null,
    currentPeriodEnd: row.currentPeriodEnd || row.current_period_end || null,
    pastDueAt: row.pastDueAt || row.past_due_at || null,
    renewalNextRetryAt: row.renewalNextRetryAt || row.renewal_next_retry_at || null,
    renewalRetryCount: Number(row.renewalRetryCount ?? row.renewal_retry_count ?? 0),
    renewalLastRetryError: row.renewalLastRetryError || row.renewal_last_retry_error || null,
    renewalRetryCycleAt: row.renewalRetryCycleAt || row.renewal_retry_cycle_at || null,
    graceEndsAt: row.graceEndsAt || row.grace_ends_at || null,
    suspendedAt: row.suspendedAt || row.suspended_at || null,
    canceledAt: row.canceledAt || row.canceled_at || null,
    provider: String(row.provider || DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER).trim().toLowerCase() || DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
    providerSubscriptionId: row.providerSubscriptionId || row.provider_subscription_id || null,
    providerLastPaymentId: row.providerLastPaymentId || row.provider_last_payment_id || null,
    lastEventAt: row.lastEventAt || row.last_event_at || null,
    createdAt: row.createdAt || row.created_at || null,
    updatedAt: row.updatedAt || row.updated_at || null,
    requestedAt: row.requestedAt || row.created_at || null,
    note: row.note || null,
    priceCents: effectiveSubscriptionPriceCents(row, plan),
    currency: String(row.currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR",
    priceOverrideEndsAt: row.priceOverrideEndsAt || row.price_override_ends_at || null,
    priceOverrideCycleLimit: normalizePositiveInt(row.priceOverrideCycleLimit || row.price_override_cycle_limit),
    priceOverrideActive: priceOverrideActive(row),
    legacy: false,
  };

  const computed = computeSubscriptionAccess(normalized);
  return {
    ...normalized,
    status: computed.status,
    hasAccess: computed.hasAccess,
    reason: computed.reason,
    accessLevel: computed.accessLevel,
    banner: computed.banner,
  };
}

async function loadLegacyChurchSubscription(churchId, client = db) {
  const id = String(churchId || "").trim();
  if (!id) return normalizeChurchSubscriptionRow(null);
  const row = await client.oneOrNone(
    `
    select
      id as "churchId",
      coalesce(operations_subscription_status, 'INACTIVE') as status,
      operations_subscription_plan as plan,
      coalesce(operations_subscription_price_cents, 49900)::int as "priceCents",
      coalesce(operations_subscription_currency, 'ZAR') as currency,
      operations_subscription_requested_at as "requestedAt",
      operations_subscription_started_at as "startedAt",
      operations_subscription_current_period_end as "currentPeriodEnd",
      operations_subscription_cancelled_at as "cancelledAt",
      operations_subscription_note as note
    from churches
    where id = $1
    `,
    [id]
  );
  return normalizeLegacySubscriptionRow(row || { churchId: id });
}

export async function loadChurchSubscription(churchId, { client = db } = {}) {
  const id = String(churchId || "").trim();
  if (!id) return normalizeChurchSubscriptionRow(null);
  try {
    const row = await client.oneOrNone(
      `
      select
        id,
        church_id as "churchId",
        plan_code as "planCode",
        status,
        has_access as "hasAccess",
        trial_starts_at as "trialStartsAt",
        trial_ends_at as "trialEndsAt",
        current_period_start as "currentPeriodStart",
        current_period_end as "currentPeriodEnd",
        past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
        price_cents as "priceCents",
        currency,
        note,
        price_override_ends_at as "priceOverrideEndsAt",
        price_override_cycle_limit as "priceOverrideCycleLimit",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from church_subscriptions
      where church_id = $1
      `,
      [id]
    );
    if (!row) {
      // No subscription row: check if the church is new enough to receive an automatic
      // 30-day trial. This avoids requiring an explicit subscription creation step for
      // brand-new churches — they get full Growth access for DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS
      // automatically, after which the standard gate applies.
      // A church that chose Starter is on Starter: free, no trial (churpay.com says so). Only other new churches get the
      // automatic Growth trial (founder 2026-10-03: "Plan Growth · R499 · renews 02 Nov but they are on Starter").
      const church = await client.oneOrNone(
        "select created_at as \"createdAt\", upper(coalesce(platform_fee_tier, '')) as tier from churches where id=$1 limit 1",
        [id]
      ).catch(() => client.oneOrNone("select created_at as \"createdAt\" from churches where id=$1 limit 1", [id]).catch(() => null));
      const churchCreatedAt = toDateOrNull(church?.createdAt);
      if (churchCreatedAt && church?.tier !== "STARTER") {
        const trialEndsAt = addDays(churchCreatedAt, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS);
        if (trialEndsAt.getTime() >= Date.now()) {
          const synthetic = {
            id: null,
            churchId: id,
            planCode: DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
            status: "TRIALING",
            hasAccess: true,
            trialStartsAt: churchCreatedAt.toISOString(),
            trialEndsAt: trialEndsAt.toISOString(),
            currentPeriodStart: churchCreatedAt.toISOString(),
            currentPeriodEnd: trialEndsAt.toISOString(),
            pastDueAt: null,
            graceEndsAt: null,
            suspendedAt: null,
            canceledAt: null,
            provider: DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
            providerSubscriptionId: null,
            providerLastPaymentId: null,
            lastEventAt: null,
            createdAt: churchCreatedAt.toISOString(),
            updatedAt: churchCreatedAt.toISOString(),
            requestedAt: null,
            note: null,
            priceCents: churchSubscriptionPlanConfig(DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE).priceCents,
            currency: churchSubscriptionPlanConfig(DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE).currency,
            priceOverrideEndsAt: null,
            priceOverrideCycleLimit: null,
            priceOverrideActive: false,
            legacy: false,
          };
          return normalizeChurchSubscriptionRow(synthetic);
        }
      }
      return normalizeChurchSubscriptionRow(null);
    }
    return normalizeChurchSubscriptionRow(row);
  } catch (err) {
    if (isMissingSubscriptionTable(err)) {
      return loadLegacyChurchSubscription(id, client);
    }
    throw err;
  }
}

async function writeSubscriptionAuditLog(
  client,
  { churchId, actorType = "SYSTEM", actorId = null, action, before = null, after = null, eventKey = null }
) {
  try {
    await client.none(
      `
      insert into church_subscription_audit_logs (
        church_id, actor_type, actor_id, action, event_key, before_json, after_json, created_at
      )
      values ($1,$2,$3,$4,$5,$6::jsonb,$7::jsonb,now())
      on conflict (event_key) where event_key is not null and btrim(event_key) <> '' do nothing
      `,
      [
        churchId,
        String(actorType || "SYSTEM").trim().toUpperCase(),
        normalizeSubscriptionAuditActorId(actorId),
        String(action || "UPDATED").trim().toUpperCase(),
        eventKey || null,
        JSON.stringify(before || {}),
        JSON.stringify(after || {}),
      ]
    );
  } catch (err) {
    if (isMissingSubscriptionTable(err)) return;
    throw err;
  }
}

async function reserveWebhookEvent(client, { churchId, provider = DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER, eventKey, payload = {} }) {
  const key = String(eventKey || "").trim();
  if (!key) return { accepted: true };
  try {
    const row = await client.oneOrNone(
      `
      insert into church_subscription_webhook_events (church_id, provider, event_key, payload_json, created_at)
      values ($1,$2,$3,$4::jsonb,now())
      on conflict (provider, event_key) do nothing
      returning id
      `,
      [churchId, String(provider || DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER).trim().toLowerCase(), key, JSON.stringify(payload || {})]
    );
    return { accepted: !!row, duplicate: !row };
  } catch (err) {
    if (isMissingSubscriptionTable(err)) return { accepted: true };
    throw err;
  }
}

function shouldReactivate(beforeStatus) {
  const status = normalizeChurchSubscriptionStatus(beforeStatus);
  return status === "SUSPENDED" || status === "CANCELED";
}

function platformFeeTierForSubscriptionPlan(planCode) {
  const normalized = normalizeChurchSubscriptionPlanCode(planCode);
  if (normalized === "CHURCH_PLUS_MONTHLY" || normalized === "CHURCH_PLUS_ANNUAL") return "CHURCH_PLUS";
  if (normalized === "GROWTH_MONTHLY" || normalized === "GROWTH_ANNUAL") return "GROWTH";
  return null;
}

async function syncLegacyChurchSubscriptionColumns(client, subscription) {
  const churchId = String(subscription?.churchId || "").trim();
  if (!churchId) return;
  const plan = churchSubscriptionPlanConfig(subscription?.planCode);
  const note = String(subscription?.note || "").trim() || null;
  const status = legacyStatusFromCanonical(subscription?.status);
  try {
    await client.none(
      `
      update churches
      set
        operations_subscription_status = $2,
        operations_subscription_plan = $3,
        operations_subscription_price_cents = $4,
        operations_subscription_currency = $5,
        operations_subscription_requested_at = coalesce(operations_subscription_requested_at, $6),
        operations_subscription_started_at = coalesce($7, operations_subscription_started_at),
        operations_subscription_current_period_end = $8,
        operations_subscription_cancelled_at = $9,
        operations_subscription_note = coalesce($10, operations_subscription_note)
      where id = $1
      `,
      [
        churchId,
        status,
        plan.legacyPlan,
        Number(subscription?.priceCents || plan.priceCents),
        String(subscription?.currency || plan.currency).trim().toUpperCase() || "ZAR",
        subscription?.requestedAt || subscription?.createdAt || null,
        subscription?.currentPeriodStart || null,
        subscription?.currentPeriodEnd || null,
        subscription?.canceledAt || null,
        note,
      ]
    );
  } catch (err) {
    if (err?.code === "42703") return;
    throw err;
  }
}

// A church whose paid plan has lapsed (suspended after grace, cancelled, trial over unpaid) pays Starter pricing: the
// Starter per-gift fee and Starter's WhatsApp allowance, both read from platform_fee_tier. Paying again puts it straight
// back on its plan below (founder 2026-10-03: "yes build it"). The demo church is never moved.
async function dropLapsedChurchToStarter(client, churchId) {
  try {
    const moved = await client.oneOrNone(
      `update churches set platform_fee_tier = 'STARTER'
        where id = $1 and upper(coalesce(platform_fee_tier, '')) in ('GROWTH', 'CHURCH_PLUS') and not coalesce(is_demo, false)
        returning id`,
      [churchId]
    );
    if (moved) console.info("[church-subscriptions] lapsed plan: church moved to Starter pricing", churchId);
    return Boolean(moved);
  } catch (err) {
    if (err?.code === "42703") return false;
    throw err;
  }
}

/** Sweep: paid plans that lapsed with time alone (grace or trial ran out) move to Starter pricing. */
export async function syncLapsedSubscriptionFeeTiers({ limit = 500 } = {}) {
  let rows = [];
  try {
    rows = await db.any(
      `select s.church_id as "churchId", s.plan_code as "planCode", s.status, s.trial_starts_at as "trialStartsAt", s.trial_ends_at as "trialEndsAt",
              s.current_period_start as "currentPeriodStart", s.current_period_end as "currentPeriodEnd", s.past_due_at as "pastDueAt",
              s.grace_ends_at as "graceEndsAt", s.suspended_at as "suspendedAt", s.canceled_at as "canceledAt"
         from church_subscriptions s join churches c on c.id = s.church_id
        where upper(coalesce(c.platform_fee_tier, '')) in ('GROWTH', 'CHURCH_PLUS') and not coalesce(c.is_demo, false)
        limit $1`,
      [limit]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, moved: 0 };
    throw err;
  }
  let moved = 0;
  for (const row of rows) {
    if (computeSubscriptionAccess(normalizeChurchSubscriptionRow(row)).hasAccess) continue;
    if (await dropLapsedChurchToStarter(db, row.churchId)) moved += 1;
  }
  return { ok: true, checked: rows.length, moved };
}

async function syncSubscriptionPlatformFeeTier(client, subscription) {
  const churchId = String(subscription?.churchId || "").trim();
  if (!churchId) return;
  const tierCode = platformFeeTierForSubscriptionPlan(subscription?.planCode);
  if (!tierCode) return;
  // lapsed: Starter pricing until it is paid again (this used to raise the tier whatever the status)
  if (!computeSubscriptionAccess(subscription).hasAccess) {
    await dropLapsedChurchToStarter(client, churchId);
    return;
  }
  try {
    await client.none(
      `
      update churches
      set platform_fee_tier = $2
      where id = $1
        and (
          platform_fee_tier is null
          or platform_fee_tier = $2
          or platform_fee_tier = 'STARTER'
          or ($2 = 'CHURCH_PLUS' and platform_fee_tier = 'GROWTH')
        )
      `,
      [churchId, tierCode]
    );
  } catch (err) {
    if (err?.code === "42703") return;
    throw err;
  }
}

// Always starts (or resets) a trial — used by super admin to manually activate Growth.
// Unlike ensureChurchTrialSubscription, this upserts unconditionally regardless of current status.
export async function startChurchTrialSubscription({
  churchId,
  planCode = DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
  trialDays = DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS,
  trialMonths = null,
  note = "",
  actorType = "SUPER",
  actorId = null,
}) {
  const id = String(churchId || "").trim();
  if (!id) throw new Error("churchId is required");
  const plan = churchSubscriptionPlanConfig(planCode);
  const now = new Date();
  const resolvedTrialMonths = normalizePositiveInt(trialMonths);
  const trialEnd = resolveChurchTrialEndAt({ startedAt: now, trialDays, trialMonths: resolvedTrialMonths });
  const trialDurationLabel = resolvedTrialMonths ? `${Math.min(resolvedTrialMonths, 24)}mo` : `${trialDays}d`;
  const trialNote = normalizeText(note, 500) || `Trial activated by super (${trialDurationLabel})`;

  return db.tx(async (t) => {
    const before = await t
      .oneOrNone(
        `
        select
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        from church_subscriptions
        where church_id = $1
        limit 1
        for update
        `,
        [id]
      )
      .catch(() => null);

    let row;
    if (before?.churchId) {
      row = await t.one(
        `
        update church_subscriptions
        set
          plan_code = $2,
          status = 'TRIALING',
          has_access = true,
          trial_starts_at = $3,
          trial_ends_at = $4,
          current_period_start = $3,
          current_period_end = $4,
          past_due_at = null,
          grace_ends_at = null,
          suspended_at = null,
          canceled_at = null,
          provider = $5,
          note = $6,
          last_event_at = now(),
          updated_at = now()
        where church_id = $1
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [id, plan.code, now.toISOString(), trialEnd.toISOString(), DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER, trialNote]
      );
    } else {
      row = await t.one(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          trial_starts_at, trial_ends_at,
          current_period_start, current_period_end,
          past_due_at, grace_ends_at, suspended_at, canceled_at,
          provider, note, last_event_at, created_at, updated_at
        )
        values ($1,$2,'TRIALING',true,$3,$4,$3,$4,null,null,null,null,$5,$6,now(),now(),now())
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [id, plan.code, now.toISOString(), trialEnd.toISOString(), DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER, trialNote]
      );
    }

    const after = normalizeChurchSubscriptionRow(row);
    await writeSubscriptionAuditLog(t, {
      churchId: id,
      actorType,
      actorId,
      action: "TRIAL_STARTED",
      before: before ? normalizeChurchSubscriptionRow(before) : null,
      after,
    });
    await syncLegacyChurchSubscriptionColumns(t, after);
    await syncSubscriptionPlatformFeeTier(t, after);
    return after;
  });
}

export async function ensureChurchTrialSubscription({
  churchId,
  planCode = DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
  actorType = "ADMIN",
  actorId = null,
  source = "admin_request",
}) {
  const id = String(churchId || "").trim();
  if (!id) return normalizeChurchSubscriptionRow(null);
  const plan = churchSubscriptionPlanConfig(planCode);

  return db.tx(async (t) => {
    let row = null;
    try {
      row = await t.oneOrNone(
        `
        select
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        from church_subscriptions
        where church_id = $1
        for update
        `,
        [id]
      );
    } catch (err) {
      if (isMissingSubscriptionTable(err)) {
        throw Object.assign(new Error("ChurPay Growth subscription is not available yet. Run migrations and retry."), {
          code: "SUBSCRIPTION_NOT_READY",
        });
      }
      throw err;
    }

    if (!row) {
      const now = new Date();
      const trialEnd = addDays(now, DEFAULT_CHURCH_SUBSCRIPTION_TRIAL_DAYS);
      row = await t.one(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          trial_starts_at, trial_ends_at,
          current_period_start, current_period_end,
          provider, last_event_at, created_at, updated_at
        )
        values (
          $1,$2,'TRIALING',true,
          $3,$4,$3,$4,
          $5,now(),now(),now()
        )
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [id, plan.code, now.toISOString(), trialEnd.toISOString(), DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER]
      );

      const after = normalizeChurchSubscriptionRow({ ...row, note: `Trial started via ${source}` });
      await writeSubscriptionAuditLog(t, {
        churchId: id,
        actorType,
        actorId,
        action: "TRIAL_STARTED",
        before: null,
        after,
      });
      await syncLegacyChurchSubscriptionColumns(t, after);
      await syncSubscriptionPlatformFeeTier(t, after);
      return after;
    }

    const before = normalizeChurchSubscriptionRow(row);
    const computed = computeSubscriptionAccess(before);
    if (before.hasAccess !== computed.hasAccess) {
      const updated = await t.one(
        `
        update church_subscriptions
        set has_access = $2, updated_at = now()
        where church_id = $1
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [id, computed.hasAccess]
      );
      const normalized = normalizeChurchSubscriptionRow(updated);
      await syncLegacyChurchSubscriptionColumns(t, normalized);
      return normalized;
    }

    return before;
  });
}

export async function setChurchSubscriptionPriceOverride({
  churchId,
  planCode = "CHURCH_PLUS_MONTHLY",
  priceCents,
  currency = "ZAR",
  months = 6,
  cycleLimit = null,
  note = null,
  actorType = "SUPER",
  actorId = null,
} = {}) {
  const id = String(churchId || "").trim();
  if (!id) throw Object.assign(new Error("churchId is required"), { code: "CHURCH_ID_REQUIRED", statusCode: 400 });
  const plan = churchSubscriptionPlanConfig(planCode);
  const safePriceCents = normalizePositiveInt(priceCents);
  if (!safePriceCents) {
    throw Object.assign(new Error("priceCents must be a positive integer."), {
      code: "INVALID_SUBSCRIPTION_PRICE",
      statusCode: 400,
    });
  }
  const safeMonths = Math.min(Math.max(Math.trunc(Number(months) || 6), 1), 24);
  const overrideEndsAt = addMonths(new Date(), safeMonths);
  const safeCycleLimit =
    normalizePositiveInt(cycleLimit) || (plan.interval === "month" ? safeMonths : null);
  const safeCurrency = String(currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR";
  const safeNote =
    normalizeText(note, 500) ||
    `${subscriptionPlanLabel(plan.code)} discount: ${formatMoneyFromCents(safePriceCents, safeCurrency)} for ${safeMonths} month(s)`;

  return db.tx(async (t) => {
    const church = await t.oneOrNone(
      "select id, created_at as \"createdAt\" from churches where id = $1 limit 1",
      [id]
    );
    if (!church?.id) {
      throw Object.assign(new Error("Church not found."), { code: "CHURCH_NOT_FOUND", statusCode: 404 });
    }

    const current = await t.oneOrNone(
      `
      select
        id,
        church_id as "churchId",
        plan_code as "planCode",
        status,
        has_access as "hasAccess",
        trial_starts_at as "trialStartsAt",
        trial_ends_at as "trialEndsAt",
        current_period_start as "currentPeriodStart",
        current_period_end as "currentPeriodEnd",
        past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
        price_cents as "priceCents",
        currency,
        note,
        price_override_ends_at as "priceOverrideEndsAt",
        price_override_cycle_limit as "priceOverrideCycleLimit",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from church_subscriptions
      where church_id = $1
      for update
      `,
      [id]
    );
    const before = current ? normalizeChurchSubscriptionRow(current) : null;

    let row = null;
    if (current?.churchId) {
      row = await t.one(
        `
        update church_subscriptions
        set
          plan_code = $2,
          price_cents = $3,
          currency = $4,
          price_override_ends_at = $5,
          price_override_cycle_limit = $6,
          note = $7,
          last_event_at = now(),
          updated_at = now()
        where church_id = $1
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [
          id,
          plan.code,
          safePriceCents,
          safeCurrency,
          overrideEndsAt.toISOString(),
          safeCycleLimit,
          safeNote,
        ]
      );
    } else {
      const churchCreatedAt = toDateOrNull(church.createdAt);
      const trialEnd = churchCreatedAt ? addDays(churchCreatedAt, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS) : null;
      const shouldKeepSyntheticTrial = !!trialEnd && trialEnd.getTime() >= Date.now();
      row = await t.one(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access,
          trial_starts_at, trial_ends_at,
          current_period_start, current_period_end,
          provider, price_cents, currency, price_override_ends_at, price_override_cycle_limit,
          note, last_event_at, created_at, updated_at
        )
        values (
          $1,$2,$3,$4,
          $5,$6,$5,$6,
          $7,$8,$9,$10,$11,
          $12,now(),now(),now()
        )
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [
          id,
          plan.code,
          shouldKeepSyntheticTrial ? "TRIALING" : "SUSPENDED",
          shouldKeepSyntheticTrial,
          shouldKeepSyntheticTrial ? churchCreatedAt.toISOString() : null,
          shouldKeepSyntheticTrial ? trialEnd.toISOString() : null,
          DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
          safePriceCents,
          safeCurrency,
          overrideEndsAt.toISOString(),
          safeCycleLimit,
          safeNote,
        ]
      );
    }

    const after = normalizeChurchSubscriptionRow(row);
    await writeSubscriptionAuditLog(t, {
      churchId: id,
      actorType,
      actorId,
      action: "PRICE_OVERRIDE_SET",
      before,
      after,
    });
    await syncLegacyChurchSubscriptionColumns(t, after);
    await syncSubscriptionPlatformFeeTier(t, after);
    return after;
  });
}

export async function applySubscriptionPaymentEvent({
  churchId,
  eventType,
  planCode = null,
  provider = DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER,
  providerPaymentId = null,
  providerSubscriptionId = null,
  eventKey = null,
  payload = {},
  actorType = "SYSTEM",
  actorId = null,
  skipConfirmationEmail = false,
  recipientEmail = null,
  recipientName = null,
  amountCents = null,
  currency = "ZAR",
}) {
  const id = String(churchId || "").trim();
  if (!id) return normalizeChurchSubscriptionRow(null);
  const normalizedEvent = String(eventType || "").trim().toUpperCase();
  if (!["PAYMENT_OK", "PAYMENT_FAILED", "CANCELED"].includes(normalizedEvent)) {
    return { ok: false, ignored: true, reason: "unsupported_event" };
  }
  const txResult = await db.tx(async (t) => {
    try {
      await t.none("select 1 from church_subscriptions limit 1");
    } catch (err) {
      if (isMissingSubscriptionTable(err)) {
        throw Object.assign(new Error("ChurPay Growth subscription is not available yet. Run migrations and retry."), {
          code: "SUBSCRIPTION_NOT_READY",
        });
      }
      throw err;
    }

    const reservation = await reserveWebhookEvent(t, {
      churchId: id,
      provider,
      eventKey,
      payload,
    });
    if (!reservation.accepted) {
      const existing = await loadChurchSubscription(id, { client: t });
      return { ok: true, duplicate: true, subscription: existing };
    }

    let current = await t.oneOrNone(
      `
      select
        id,
        church_id as "churchId",
        plan_code as "planCode",
        status,
        has_access as "hasAccess",
        trial_starts_at as "trialStartsAt",
        trial_ends_at as "trialEndsAt",
        current_period_start as "currentPeriodStart",
        current_period_end as "currentPeriodEnd",
        past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
        price_cents as "priceCents",
        currency,
        note,
        price_override_ends_at as "priceOverrideEndsAt",
        price_override_cycle_limit as "priceOverrideCycleLimit",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from church_subscriptions
      where church_id = $1
      for update
      `,
      [id]
    );

    if (!current) {
      const seedPlan = churchSubscriptionPlanConfig(planCode);
      current = await t.one(
        `
        insert into church_subscriptions (
          church_id, plan_code, status, has_access, provider, created_at, updated_at
        )
        values ($1,$2,'SUSPENDED',false,$3,now(),now())
        returning
          id,
          church_id as "churchId",
          plan_code as "planCode",
          status,
          has_access as "hasAccess",
          trial_starts_at as "trialStartsAt",
          trial_ends_at as "trialEndsAt",
          current_period_start as "currentPeriodStart",
          current_period_end as "currentPeriodEnd",
          past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
          price_cents as "priceCents",
          currency,
          note,
          price_override_ends_at as "priceOverrideEndsAt",
          price_override_cycle_limit as "priceOverrideCycleLimit",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [id, seedPlan.code, provider]
      );
    }

    const before = normalizeChurchSubscriptionRow(current);
    const now = new Date();
    const nextPlan = churchSubscriptionPlanConfig(planCode || before.planCode);
    const update = {
      planCode: nextPlan.code,
      status: before.status,
      trialStartsAt: before.trialStartsAt,
      trialEndsAt: before.trialEndsAt,
      currentPeriodStart: before.currentPeriodStart,
      currentPeriodEnd: before.currentPeriodEnd,
      pastDueAt: before.pastDueAt,
      graceEndsAt: before.graceEndsAt,
      suspendedAt: before.suspendedAt,
      canceledAt: before.canceledAt,
      provider: String(provider || before.provider || DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER).trim().toLowerCase(),
      providerSubscriptionId: providerSubscriptionId || before.providerSubscriptionId || null,
      providerLastPaymentId: providerPaymentId || before.providerLastPaymentId || null,
      note: before.note || null,
    };

    if (normalizedEvent === "PAYMENT_OK") {
      const retryCycleAt = toDateOrNull(payload?.retryCycleAt);
      const providerNextPaymentDate = toDateOrNull(payload?.providerNextPaymentDate);
      if (
        isValidDate(retryCycleAt) &&
        isValidDate(providerNextPaymentDate) &&
        providerNextPaymentDate.getTime() > now.getTime() &&
        providerNextPaymentDate.getTime() > retryCycleAt.getTime()
      ) {
        update.status = "ACTIVE";
        update.currentPeriodStart = retryCycleAt.toISOString();
        update.currentPeriodEnd = providerNextPaymentDate.toISOString();
        update.pastDueAt = null;
        update.graceEndsAt = null;
        update.suspendedAt = null;
        update.canceledAt = null;
      } else {
      const baseStart = (() => {
        const existingEnd = toDateOrNull(before.currentPeriodEnd);
        if (isValidDate(existingEnd) && existingEnd.getTime() > now.getTime()) return existingEnd;
        return now;
      })();
      const periodEnd = addPlanInterval(baseStart, nextPlan.interval);
      update.status = "ACTIVE";
      update.currentPeriodStart = baseStart.toISOString();
      update.currentPeriodEnd = periodEnd.toISOString();
      update.pastDueAt = null;
      update.graceEndsAt = null;
      update.suspendedAt = null;
      update.canceledAt = null;
      }
    } else if (normalizedEvent === "PAYMENT_FAILED") {
      // Providers can describe the same failed renewal in several webhook events.
      // Keep its original grace window and delivery/retry identity.
      const pastDueAt = toDateOrNull(before.pastDueAt) || now;
      update.status = "PAST_DUE";
      update.pastDueAt = pastDueAt.toISOString();
      update.graceEndsAt = addDays(pastDueAt, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS).toISOString();
      update.suspendedAt = null;
      update.canceledAt = null;
    } else if (normalizedEvent === "CANCELED") {
      update.status = "CANCELED";
      update.canceledAt = before.canceledAt || now.toISOString();
      update.suspendedAt = before.suspendedAt || now.toISOString();
      update.pastDueAt = null;
      update.graceEndsAt = null;
    }

    const computed = computeSubscriptionAccess({
      ...before,
      ...update,
    });
    const updated = await t.one(
      `
      update church_subscriptions
      set
        plan_code = $2,
        status = $3,
        has_access = $4,
        trial_starts_at = $5,
        trial_ends_at = $6,
        current_period_start = $7,
        current_period_end = $8,
        past_due_at = $9,
        grace_ends_at = $10,
        suspended_at = $11,
        canceled_at = $12,
        provider = $13,
        provider_subscription_id = $14,
        provider_last_payment_id = $15,
        renewal_retry_cycle_at = case when $16 = 'PAYMENT_FAILED' then coalesce(renewal_retry_cycle_at, now()) else null end,
        renewal_retry_count = case when $16 = 'PAYMENT_FAILED' then renewal_retry_count else 0 end,
        renewal_next_retry_at = case when $16 = 'PAYMENT_FAILED' then case when renewal_retry_cycle_at is null then now() + interval '3 days' else renewal_next_retry_at end else null end,
        renewal_last_retry_at = case when $16 = 'PAYMENT_FAILED' then renewal_last_retry_at else null end,
        renewal_last_retry_error = case when $16 = 'PAYMENT_FAILED' then coalesce($17, renewal_last_retry_error) else null end,
        last_event_at = now(),
        updated_at = now()
      where church_id = $1
      returning
        id,
        church_id as "churchId",
        plan_code as "planCode",
        status,
        has_access as "hasAccess",
        trial_starts_at as "trialStartsAt",
        trial_ends_at as "trialEndsAt",
        current_period_start as "currentPeriodStart",
        current_period_end as "currentPeriodEnd",
        past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
        price_cents as "priceCents",
        currency,
        note,
        price_override_ends_at as "priceOverrideEndsAt",
        price_override_cycle_limit as "priceOverrideCycleLimit",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [
        id,
        nextPlan.code,
        normalizeChurchSubscriptionStatus(update.status),
        computed.hasAccess,
        toIsoOrNull(update.trialStartsAt),
        toIsoOrNull(update.trialEndsAt),
        toIsoOrNull(update.currentPeriodStart),
        toIsoOrNull(update.currentPeriodEnd),
        toIsoOrNull(update.pastDueAt),
        toIsoOrNull(update.graceEndsAt),
        toIsoOrNull(update.suspendedAt),
        toIsoOrNull(update.canceledAt),
        update.provider,
        update.providerSubscriptionId,
        update.providerLastPaymentId,
        normalizedEvent,
        normalizeText(payload?.data?.transaction?.gateway_response || payload?.data?.gateway_response || payload?.gateway_response || "", 1000) || null,
      ]
    );
    const after = normalizeChurchSubscriptionRow(updated);

    if (before.planCode !== nextPlan.code) {
      await writeSubscriptionAuditLog(t, {
        churchId: id,
        actorType,
        actorId,
        action: "PLAN_CHANGED",
        eventKey: eventKey ? `${eventKey}:PLAN` : null,
        before,
        after,
      });
    }

    if (normalizedEvent === "PAYMENT_OK" && shouldReactivate(before.status)) {
      await writeSubscriptionAuditLog(t, {
        churchId: id,
        actorType,
        actorId,
        action: "REACTIVATED",
        eventKey,
        before,
        after,
      });
    }

    await writeSubscriptionAuditLog(t, {
      churchId: id,
      actorType,
      actorId,
      action: normalizedEvent,
      eventKey,
      before,
      after,
    });

    if (normalizedEvent === "PAYMENT_FAILED") {
      await writeSubscriptionAuditLog(t, {
        churchId: id,
        actorType,
        actorId,
        action: "GRACE_STARTED",
        eventKey: eventKey ? `${eventKey}:GRACE` : null,
        before,
        after,
      });
    }

    await syncLegacyChurchSubscriptionColumns(t, after);
    if (normalizedEvent === "PAYMENT_OK") {
      await syncSubscriptionPlatformFeeTier(t, after);
    }
    return { ok: true, duplicate: false, subscription: after };
  });

  // Every card payment gets its invoice (issued PAID, once per Paystack payment). Loaded lazily because the invoice
  // module imports this one; it must never get in the way of the payment itself.
  const paidSub = txResult?.subscription;
  if (normalizedEvent === "PAYMENT_OK" && !txResult?.duplicate && String(provider || "").toLowerCase() === "paystack" && providerPaymentId && Number(amountCents) > 0 && paidSub?.currentPeriodStart && paidSub?.currentPeriodEnd) {
    try {
      const { recordPaidCardInvoice } = await import("./subscription-invoices.js");
      await recordPaidCardInvoice({ churchId: id, planCode: paidSub.planCode, periodStart: paidSub.currentPeriodStart, periodEnd: paidSub.currentPeriodEnd, amountCents, reference: providerPaymentId });
    } catch (err) {
      console.error("[church-subscriptions] card payment invoice failed", err?.message || err);
    }
  }

  if (normalizedEvent === "PAYMENT_OK" && !txResult?.duplicate && !skipConfirmationEmail) {
    try {
      const emailPayload = await buildGrowthSubscriptionConfirmationPayload({
        churchId: id,
        planCode: txResult?.subscription?.planCode || planCode,
        periodEnd: txResult?.subscription?.currentPeriodEnd || null,
        providerPaymentId: providerPaymentId || null,
        recipientEmail,
        recipientName,
        amountCents,
        currency,
      });
      if (emailPayload?.to) {
        const delivery = await sendEmail(emailPayload);
        return { ...txResult, email: { ok: true, to: emailPayload.to, delivery } };
      }
      return { ...txResult, email: { ok: false, skipped: true, reason: "recipient_missing" } };
    } catch (err) {
      console.error("[church-subscriptions] subscription confirmation email failed", err?.message || err);
      return { ...txResult, email: { ok: false, error: "delivery_failed" } };
    }
  }

  return txResult;
}

export async function reconcileSubscriptions({ limit = 1000 } = {}) {
  const safeLimit = Math.min(Math.max(Math.trunc(Number(limit) || 1000), 1), 5000);
  try {
    const rows = await db.manyOrNone(
      `
      select church_id as "churchId"
      from church_subscriptions
      order by updated_at asc
      limit $1
      `,
      [safeLimit]
    );

    let processed = 0;
    let transitioned = 0;

    for (const row of rows) {
      const churchId = String(row?.churchId || "").trim();
      if (!churchId) continue;
      processed += 1;
      const result = await db.tx(async (t) => {
        const current = await t.oneOrNone(
          `
          select
            id,
            church_id as "churchId",
            plan_code as "planCode",
            status,
            has_access as "hasAccess",
            trial_starts_at as "trialStartsAt",
            trial_ends_at as "trialEndsAt",
            current_period_start as "currentPeriodStart",
            current_period_end as "currentPeriodEnd",
            past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
            grace_ends_at as "graceEndsAt",
            suspended_at as "suspendedAt",
            canceled_at as "canceledAt",
            provider,
            provider_subscription_id as "providerSubscriptionId",
            provider_last_payment_id as "providerLastPaymentId",
            last_event_at as "lastEventAt",
            price_cents as "priceCents",
            currency,
            note,
            price_override_ends_at as "priceOverrideEndsAt",
            price_override_cycle_limit as "priceOverrideCycleLimit",
            created_at as "createdAt",
            updated_at as "updatedAt"
          from church_subscriptions
          where church_id = $1
          for update
          `,
          [churchId]
        );
        if (!current) return { transitioned: false };

        const before = normalizeChurchSubscriptionRow(current);
        const now = new Date();
        const next = {
          status: before.status,
          pastDueAt: before.pastDueAt,
          graceEndsAt: before.graceEndsAt,
          suspendedAt: before.suspendedAt,
          canceledAt: before.canceledAt,
        };
        let action = null;

        if (before.status === "ACTIVE") {
          const end = toDateOrNull(before.currentPeriodEnd);
          if (isValidDate(end) && end.getTime() < now.getTime()) {
            const pastDueAt = toDateOrNull(before.pastDueAt) || now;
            next.status = "PAST_DUE";
            next.pastDueAt = pastDueAt.toISOString();
            next.graceEndsAt = before.graceEndsAt || addDays(pastDueAt, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS).toISOString();
            action = "PAYMENT_FAILED";
          }
        } else if (before.status === "TRIALING") {
          const trialEnd =
            toDateOrNull(before.trialEndsAt) ||
            (toDateOrNull(before.trialStartsAt)
              ? addDays(before.trialStartsAt, DEFAULT_CHURCH_SUBSCRIPTION_TRIAL_DAYS)
              : null);
          if (isValidDate(trialEnd) && trialEnd.getTime() < now.getTime()) {
            next.status = "SUSPENDED";
            next.suspendedAt = before.suspendedAt || now.toISOString();
            action = "SUSPENDED";
          }
        } else if (before.status === "PAST_DUE") {
          const graceEnd = toDateOrNull(before.graceEndsAt || addDays(before.pastDueAt || now, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS));
          next.graceEndsAt = graceEnd ? graceEnd.toISOString() : null;
          if (graceEnd && graceEnd.getTime() < now.getTime()) {
            next.status = "SUSPENDED";
            next.suspendedAt = before.suspendedAt || now.toISOString();
            action = "SUSPENDED";
          } else if (before.status !== "GRACE") {
            next.status = "GRACE";
            action = "GRACE_STARTED";
          }
        } else if (before.status === "GRACE") {
          const graceEnd = toDateOrNull(before.graceEndsAt || addDays(before.pastDueAt || now, DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS));
          next.graceEndsAt = graceEnd ? graceEnd.toISOString() : null;
          if (graceEnd && graceEnd.getTime() < now.getTime()) {
            next.status = "SUSPENDED";
            next.suspendedAt = before.suspendedAt || now.toISOString();
            action = "SUSPENDED";
          }
        }

        const computed = computeSubscriptionAccess({
          ...before,
          ...next,
        });
        const changed =
          normalizeChurchSubscriptionStatus(next.status) !== before.status ||
          computed.hasAccess !== before.hasAccess ||
          toIsoOrNull(next.graceEndsAt) !== toIsoOrNull(before.graceEndsAt) ||
          toIsoOrNull(next.pastDueAt) !== toIsoOrNull(before.pastDueAt) ||
          toIsoOrNull(next.suspendedAt) !== toIsoOrNull(before.suspendedAt);

        if (!changed) return { transitioned: false };

        const updated = await t.one(
          `
          update church_subscriptions
          set
            status = $2,
            has_access = $3,
            past_due_at = $4,
            grace_ends_at = $5,
            suspended_at = $6,
            renewal_retry_cycle_at = case when $7 = 'PAYMENT_FAILED' then coalesce(renewal_retry_cycle_at, now()) else renewal_retry_cycle_at end,
            renewal_retry_count = case when $7 = 'PAYMENT_FAILED' then 0 else renewal_retry_count end,
            renewal_next_retry_at = case when $7 = 'PAYMENT_FAILED' then coalesce(renewal_next_retry_at, now() + interval '3 days') else renewal_next_retry_at end,
            renewal_last_retry_error = case when $7 = 'PAYMENT_FAILED' then null else renewal_last_retry_error end,
            last_event_at = now(),
            updated_at = now()
          where church_id = $1
          returning
            id,
            church_id as "churchId",
            plan_code as "planCode",
            status,
            has_access as "hasAccess",
            trial_starts_at as "trialStartsAt",
            trial_ends_at as "trialEndsAt",
            current_period_start as "currentPeriodStart",
            current_period_end as "currentPeriodEnd",
            past_due_at as "pastDueAt",
        renewal_next_retry_at as "renewalNextRetryAt",
        renewal_retry_count as "renewalRetryCount",
        renewal_last_retry_error as "renewalLastRetryError",
        renewal_retry_cycle_at as "renewalRetryCycleAt",
            grace_ends_at as "graceEndsAt",
            suspended_at as "suspendedAt",
            canceled_at as "canceledAt",
            provider,
            provider_subscription_id as "providerSubscriptionId",
            provider_last_payment_id as "providerLastPaymentId",
            last_event_at as "lastEventAt",
            price_cents as "priceCents",
            currency,
            note,
            price_override_ends_at as "priceOverrideEndsAt",
            price_override_cycle_limit as "priceOverrideCycleLimit",
            created_at as "createdAt",
            updated_at as "updatedAt"
          `,
          [
            churchId,
            normalizeChurchSubscriptionStatus(next.status),
            computed.hasAccess,
            toIsoOrNull(next.pastDueAt),
            toIsoOrNull(next.graceEndsAt),
            toIsoOrNull(next.suspendedAt),
            action,
          ]
        );
        const after = normalizeChurchSubscriptionRow(updated);
        await syncLegacyChurchSubscriptionColumns(t, after);
        if (action) {
          await writeSubscriptionAuditLog(t, {
            churchId,
            actorType: "SYSTEM",
            actorId: null,
            action,
            before,
            after,
          });
        }
        return { transitioned: true };
      });

      if (result?.transitioned) transitioned += 1;
    }

    return { ok: true, processed, transitioned };
  } catch (err) {
    if (isMissingSubscriptionTable(err)) {
      return { ok: true, skipped: true, reason: "subscription_schema_missing", processed: 0, transitioned: 0 };
    }
    throw err;
  }
}

export async function sendSubscriptionLifecycleReminderEmails({ limit = 250, noticeDays = null } = {}) {
  const safeLimit = Math.min(Math.max(Math.trunc(Number(limit) || 250), 1), 1000);
  const days = parseNoticeDays(
    noticeDays ?? process.env.SUBSCRIPTION_REMINDER_EMAIL_NOTICE_DAYS,
    DEFAULT_SUBSCRIPTION_EMAIL_NOTICE_DAYS
  );
  try {
    const rows = await db.manyOrNone(
      `
      with admin_recipients as (
        select distinct on (m.church_id)
          m.church_id,
          m.email as "recipientEmail",
          m.full_name as "recipientName"
        from members m
        where lower(m.role) = 'admin'
          and coalesce(m.email, '') <> ''
        order by m.church_id, m.created_at asc
      ),
      due_reminders as (
        select
          'TRIAL_ENDING'::text as "reminderType",
          s.church_id as "churchId",
          c.name as "churchName",
          s.plan_code as "planCode",
          s.trial_ends_at as "dueAt",
          coalesce(s.currency, c.operations_subscription_currency, 'ZAR') as "currency",
          coalesce(
            case
              when s.price_cents is not null
                and (s.price_override_ends_at is null or s.price_override_ends_at >= now())
              then s.price_cents
              else null
            end,
            case
              when s.plan_code = 'CHURCH_PLUS_ANNUAL' then 1499900
              when s.plan_code = 'CHURCH_PLUS_MONTHLY' then 149900
              when s.plan_code = 'GROWTH_ANNUAL' then 499900
              else 49900
            end
          )::int as "amountCents",
          a."recipientEmail",
          a."recipientName"
        from church_subscriptions s
        join churches c on c.id = s.church_id
        left join admin_recipients a on a.church_id = s.church_id
        where s.status = 'TRIALING'
          and s.trial_ends_at is not null
          and s.trial_ends_at >= now()
          and s.trial_ends_at <= now() + ($1::int * interval '1 day')
          and false -- trial notices moved to subscription-notice-jobs.js (30, 14, 7 and 2 days, church and owner)
        union all
        select
          'RENEWAL_NOTICE'::text as "reminderType",
          s.church_id as "churchId",
          c.name as "churchName",
          s.plan_code as "planCode",
          s.current_period_end as "dueAt",
          coalesce(s.currency, c.operations_subscription_currency, 'ZAR') as "currency",
          coalesce(
            case
              when s.price_cents is not null
                and (s.price_override_ends_at is null or s.price_override_ends_at >= now())
              then s.price_cents
              else null
            end,
            case
              when s.plan_code = 'CHURCH_PLUS_ANNUAL' then 1499900
              when s.plan_code = 'CHURCH_PLUS_MONTHLY' then 149900
              when s.plan_code = 'GROWTH_ANNUAL' then 499900
              else 49900
            end
          )::int as "amountCents",
          a."recipientEmail",
          a."recipientName"
        from church_subscriptions s
        join churches c on c.id = s.church_id
        left join admin_recipients a on a.church_id = s.church_id
        where s.status = 'ACTIVE'
          and s.current_period_end is not null
          and s.current_period_end >= now()
          and s.current_period_end <= now() + ($1::int * interval '1 day')
          and lower(coalesce(s.provider, '')) <> 'eft' -- invoice payers get their invoice from subscription-notice-jobs.js
      )
      select *
      from due_reminders r
      where not exists (
        select 1
        from church_subscription_audit_logs l
        where l.event_key = concat('EMAIL:', r."reminderType", ':', r."churchId"::text, ':', to_char(r."dueAt" at time zone 'UTC', 'YYYY-MM-DD'))
      )
      order by r."dueAt" asc
      limit $2
      `,
      [days, safeLimit]
    );

    let sent = 0;
    let skipped = 0;
    let failed = 0;
    const errors = [];

    for (const row of rows) {
      const churchId = String(row?.churchId || "").trim();
      const reminderType = String(row?.reminderType || "").trim();
      const dueKey = subscriptionNoticeDateKey(row?.dueAt);
      const eventKey = `EMAIL:${reminderType}:${churchId}:${dueKey}`;
      if (!churchId || !reminderType || !dueKey) {
        skipped += 1;
        continue;
      }

      try {
        const emailPayload =
          reminderType === "TRIAL_ENDING"
            ? await buildGrowthSubscriptionTrialEndingPayload({
                churchId,
                churchName: row?.churchName || "",
                recipientEmail: row?.recipientEmail || null,
                recipientName: row?.recipientName || null,
                planCode: row?.planCode || DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
                trialEndsAt: row?.dueAt || null,
              })
            : await buildGrowthSubscriptionRenewalNoticePayload({
                churchId,
                churchName: row?.churchName || "",
                recipientEmail: row?.recipientEmail || null,
                recipientName: row?.recipientName || null,
                planCode: row?.planCode || DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE,
                renewalAt: row?.dueAt || null,
                amountCents: row?.amountCents,
                currency: row?.currency || "ZAR",
              });

        if (!emailPayload?.to) {
          skipped += 1;
          continue;
        }

        const duplicate = await db.oneOrNone(
          `
          select 1
          from church_subscription_audit_logs
          where event_key = $1
          limit 1
          `,
          [eventKey]
        );
        if (duplicate) {
          skipped += 1;
          continue;
        }

        await sendEmail(emailPayload);
        await writeSubscriptionAuditLog(db, {
          churchId,
          actorType: "SYSTEM",
          action: reminderType === "TRIAL_ENDING" ? "TRIAL_ENDING_EMAIL_SENT" : "RENEWAL_NOTICE_EMAIL_SENT",
          eventKey,
          before: null,
          after: {
            reminderType,
            dueAt: toIsoOrNull(row?.dueAt),
            dueDate: formatEmailDate(row?.dueAt),
            recipientEmail: emailPayload.to,
          },
        });
        sent += 1;
      } catch (err) {
        failed += 1;
        errors.push({ churchId, reminderType, error: err?.message || String(err) });
        console.error("[church-subscriptions] lifecycle reminder email failed", {
          churchId,
          reminderType,
          error: err?.message || err,
        });
      }
    }

    return {
      ok: true,
      noticeDays: days,
      checked: rows.length,
      sent,
      skipped,
      failed,
      errors: errors.slice(0, 10),
    };
  } catch (err) {
    if (isMissingSubscriptionTable(err)) {
      return {
        ok: true,
        skipped: true,
        reason: "subscription_schema_missing",
        noticeDays: days,
        checked: 0,
        sent: 0,
        failed: 0,
      };
    }
    throw err;
  }
}

export async function upsertSubscriptionAccessCache(churchId, { client = db } = {}) {
  const current = await loadChurchSubscription(churchId, { client });
  try {
    await client.none(
      `
      update church_subscriptions
      set has_access = $2, updated_at = now()
      where church_id = $1
      `,
      [churchId, !!current.hasAccess]
    );
  } catch (err) {
    if (isMissingSubscriptionTable(err)) return current;
    throw err;
  }
  return current;
}

export function buildSubscriptionEventKey({ eventType, providerPaymentId, paymentIntentId, churchId }) {
  const event = String(eventType || "UNKNOWN").trim().toUpperCase();
  const providerId = String(providerPaymentId || "").trim();
  const intentId = String(paymentIntentId || "").trim();
  const church = String(churchId || "").trim();
  if (providerId) return `${event}:${providerId}`;
  if (intentId) return `${event}:${intentId}`;
  if (church) return `${event}:${church}`;
  return `${event}:UNKNOWN`;
}
