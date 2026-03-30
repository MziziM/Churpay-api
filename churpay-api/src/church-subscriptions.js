import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

export const CHURCH_SUBSCRIPTION_STATUSES = new Set(["TRIALING", "ACTIVE", "PAST_DUE", "GRACE", "SUSPENDED", "CANCELED"]);
export const CHURCH_SUBSCRIPTION_ACCESS_LEVELS = new Set(["FULL", "LIMITED", "LOCKED"]);
export const CHURCH_SUBSCRIPTION_BANNERS = new Set(["trial_ending", "payment_failed", "grace_ending", "locked"]);
export const CHURCH_SUBSCRIPTION_PLAN_CODES = new Set(["GROWTH_MONTHLY", "GROWTH_ANNUAL"]);

export const DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE = "GROWTH_MONTHLY";
export const DEFAULT_CHURCH_SUBSCRIPTION_PROVIDER = "payfast";
export const DEFAULT_CHURCH_SUBSCRIPTION_TRIAL_DAYS = 14;
export const DEFAULT_CHURCH_SUBSCRIPTION_GRACE_DAYS = 7;
export const TRIAL_ENDING_BANNER_DAYS = 3;
export const GRACE_ENDING_BANNER_DAYS = 2;

const PLAN_CONFIG = Object.freeze({
  GROWTH_MONTHLY: Object.freeze({
    code: "GROWTH_MONTHLY",
    legacyPlan: "churpay_growth_monthly_499",
    priceCents: 49900,
    currency: "ZAR",
    interval: "month",
    payfastFrequency: 3,
  }),
  GROWTH_ANNUAL: Object.freeze({
    code: "GROWTH_ANNUAL",
    legacyPlan: "churpay_growth_annual_4990",
    priceCents: 499000,
    currency: "ZAR",
    interval: "year",
    payfastFrequency: 6,
  }),
});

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
  const planLabel = plan.code === "GROWTH_ANNUAL" ? "Growth Annual" : "Growth Monthly";
  const intervalLabel = plan.code === "GROWTH_ANNUAL" ? "year" : "month";
  const billedAmount = formatMoneyFromCents(
    Number.isFinite(Number(amountCents)) ? Number(amountCents) : Number(plan.priceCents || 0),
    currency || plan.currency || "ZAR"
  );
  const periodEndsLabel = formatEmailDateTime(periodEnd);
  const reference = normalizeText(providerPaymentId, 120);
  const message = buildBrandedInfoEmail({
    subject: `ChurPay Growth subscription confirmed (${planLabel})`,
    recipientName: safeRecipientName || "Church admin",
    headline: "Growth Subscription Confirmed",
    intro: `Your ChurPay Growth subscription is active for ${normalizeText(church?.name || "your church", 160)}.`,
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
  if (key === "CHURPAY_GROWTH_ANNUAL_4990") return "GROWTH_ANNUAL";
  return DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE;
}

export function churchSubscriptionPlanConfig(planCode) {
  return PLAN_CONFIG[normalizeChurchSubscriptionPlanCode(planCode)] || PLAN_CONFIG[DEFAULT_CHURCH_SUBSCRIPTION_PLAN_CODE];
}

export function computeSubscriptionAccess(subscription, nowValue = new Date()) {
  const now = toDateOrNull(nowValue) || new Date();
  const status = normalizeChurchSubscriptionStatus(subscription?.status);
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
    hasAccess = false;
    reason = "canceled";
    accessLevel = "LOCKED";
    banner = "locked";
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
    priceCents: Number.isFinite(Number(row?.priceCents)) ? Number(row.priceCents) : plan.priceCents,
    currency: String(row?.currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR",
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
    priceCents: Number.isFinite(Number(row.priceCents)) ? Number(row.priceCents) : plan.priceCents,
    currency: String(row.currency || plan.currency || "ZAR").trim().toUpperCase() || "ZAR",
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
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from church_subscriptions
      where church_id = $1
      `,
      [id]
    );
    if (!row) return normalizeChurchSubscriptionRow(null);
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
      `,
      [
        churchId,
        String(actorType || "SYSTEM").trim().toUpperCase(),
        actorId || null,
        String(action || "UPDATED").trim().toUpperCase(),
        eventKey || null,
        JSON.stringify(before || {}),
        JSON.stringify(after || {}),
      ]
    );
  } catch (err) {
    if (isMissingSubscriptionTable(err)) return;
    if (err?.code === "23505" && eventKey) return;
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
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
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
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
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
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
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
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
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
          grace_ends_at as "graceEndsAt",
          suspended_at as "suspendedAt",
          canceled_at as "canceledAt",
          provider,
          provider_subscription_id as "providerSubscriptionId",
          provider_last_payment_id as "providerLastPaymentId",
          last_event_at as "lastEventAt",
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
    } else if (normalizedEvent === "PAYMENT_FAILED") {
      const pastDueAt = now;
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
        grace_ends_at as "graceEndsAt",
        suspended_at as "suspendedAt",
        canceled_at as "canceledAt",
        provider,
        provider_subscription_id as "providerSubscriptionId",
        provider_last_payment_id as "providerLastPaymentId",
        last_event_at as "lastEventAt",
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
    return { ok: true, duplicate: false, subscription: after };
  });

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
            grace_ends_at as "graceEndsAt",
            suspended_at as "suspendedAt",
            canceled_at as "canceledAt",
            provider,
            provider_subscription_id as "providerSubscriptionId",
            provider_last_payment_id as "providerLastPaymentId",
            last_event_at as "lastEventAt",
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
            grace_ends_at as "graceEndsAt",
            suspended_at as "suspendedAt",
            canceled_at as "canceledAt",
            provider,
            provider_subscription_id as "providerSubscriptionId",
            provider_last_payment_id as "providerLastPaymentId",
            last_event_at as "lastEventAt",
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
