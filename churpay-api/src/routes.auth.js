import express from "express";
import bcrypt from "bcryptjs";
import crypto from "node:crypto";
import { db } from "./db.js";
import {
  authenticateSuperAdmin,
  buildAccountCapabilities,
  getResolvedSuperAdminConfig,
  normalizeAccountType,
  normalizeDeviceMode,
  requireAuth,
  requireAdmin,
  signSuperToken,
  signUserToken,
  verifyRefreshableUserToken,
  loadValidSessionMember,
  signOutToken,
} from "./auth.js";
import { ensureUniqueJoinCode, normalizeJoinCode } from "./join-code.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedCodeEmail } from "./email-branding.js";
import {
  createVerificationChallenge,
  verificationCodeMatches,
  verificationExpired,
  verificationTokenMatches,
} from "./email-verification.js";
import {
  adminTwoFactorEnabled,
  issueLoginTwoFactorChallenge,
  resendLoginTwoFactorChallenge,
  superTwoFactorEnabled,
  verifyLoginTwoFactorChallenge,
} from "./login-two-factor.js";
import { assertChurchCanAddMember, isMemberCapacityLimitError } from "./platform-member-limits.js";
import { normalizeDeviceUsername } from "./device-credentials.js";
import { normalizeChurchServiceSchedule } from "./church-service-schedule.js";
import { loadChurchLook } from "./church-look.js";
import { normalizeMemberGender, readMemberGender, saveMemberGender } from "./member-gender.js";

const router = express.Router();
const GOOGLE_TOKENINFO_URL = "https://oauth2.googleapis.com/tokeninfo";
const GOOGLE_MEMBER_AUTH_MODES = new Set(["login", "register", "continue"]);
const APPLE_KEYS_URL = "https://appleid.apple.com/auth/keys";
const APPLE_ISSUER = "https://appleid.apple.com";
const DEFAULT_APPLE_AUDIENCE = "com.churgroup.churpaydemo";
const VISITOR_PROFILE_TAG_KEYS = new Set(["visitor", "visitors"]);
const CHURCH_MEMBER_BAPTISM_STATUSES = new Set(["YES", "NO", "UNKNOWN"]);
const MEMBER_EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/i;
const REQUIRED_CHURCH_FUNDS = [
  { code: "general", name: "General Offering" },
  { code: "tithe", name: "Tithe" },
];
const CHURCH_PROFILE_DETAIL_FIELDS = [
  { key: "addressLine1", column: "address_line1", maxLen: 180 },
  { key: "addressLine2", column: "address_line2", maxLen: 180 },
  { key: "city", column: "city", maxLen: 120 },
  { key: "province", column: "province", maxLen: 120 },
  { key: "postalCode", column: "postal_code", maxLen: 40 },
  { key: "country", column: "country", maxLen: 120 },
  { key: "contactName", column: "contact_name", maxLen: 180 },
  { key: "contactPhone", column: "contact_phone", maxLen: 80 },
  { key: "contactEmail", column: "contact_email", maxLen: 180 },
  { key: "pastorFullName", column: "pastor_full_name", maxLen: 180 },
  { key: "pastorPhone", column: "pastor_phone", maxLen: 80 },
  { key: "pastorEmail", column: "pastor_email", maxLen: 180 },
];
const CHURCH_PROFILE_SELECT_COLUMNS = `
  id,
  name,
  join_code,
  logo_url,
  address_line1,
  address_line2,
  city,
  province,
  postal_code,
  country,
  contact_name,
  contact_phone,
  contact_email,
  pastor_full_name,
  pastor_phone,
  pastor_email,
  admin_portal_settings,
  coalesce(active, true) as active,
  created_at
`;
let appleJwksCache = { keys: [], expiresAt: 0 };

function sendMemberCapacityError(res, err) {
  return res.status(Number(err?.statusCode || 402)).json({
    error: err?.message || "This church has reached its member limit.",
    code: "MEMBER_LIMIT_REACHED",
    memberCapacity: err?.memberCapacity || null,
  });
}

function normalizeEmail(email) {
  if (!email) return null;
  const trimmed = String(email).trim().toLowerCase();
  if (!trimmed) return null;
  return MEMBER_EMAIL_REGEX.test(trimmed) ? trimmed : null;
}

function decodeJwtSegment(segment) {
  try {
    return JSON.parse(Buffer.from(String(segment || ""), "base64url").toString("utf8"));
  } catch (_err) {
    return null;
  }
}

function getAppleAllowedAudiences() {
  const raw = [
    process.env.APPLE_SIGN_IN_AUDIENCES,
    process.env.APPLE_CLIENT_ID,
    process.env.IOS_BUNDLE_IDENTIFIER,
    process.env.IOS_BUNDLE_ID,
    DEFAULT_APPLE_AUDIENCE,
  ]
    .filter(Boolean)
    .join(",");
  return new Set(
    raw
      .split(",")
      .map((value) => String(value || "").trim())
      .filter(Boolean)
  );
}

async function fetchAppleJwks() {
  if (appleJwksCache.expiresAt > Date.now() && appleJwksCache.keys.length) {
    return appleJwksCache.keys;
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 8000);
  try {
    const response = await fetch(APPLE_KEYS_URL, { signal: controller.signal });
    if (!response.ok) {
      throw Object.assign(new Error(`Apple keys request failed (${response.status})`), {
        statusCode: 503,
      });
    }
    const payload = await response.json();
    const keys = Array.isArray(payload?.keys) ? payload.keys : [];
    if (!keys.length) {
      throw Object.assign(new Error("Apple keys response was empty"), { statusCode: 503 });
    }
    appleJwksCache = { keys, expiresAt: Date.now() + 6 * 60 * 60 * 1000 };
    return keys;
  } finally {
    clearTimeout(timer);
  }
}

function verifyAppleJwtSignature({ token, header, jwk }) {
  if (!token || !header || !jwk) return false;
  const parts = String(token).split(".");
  if (parts.length !== 3) return false;
  try {
    const publicKey = crypto.createPublicKey({ key: jwk, format: "jwk" });
    const verifier = crypto.createVerify("RSA-SHA256");
    verifier.update(`${parts[0]}.${parts[1]}`);
    verifier.end();
    return verifier.verify(publicKey, Buffer.from(parts[2], "base64url"));
  } catch (_err) {
    return false;
  }
}

async function verifyAppleIdentityToken(identityToken) {
  const token = String(identityToken || "").trim();
  if (!token) {
    throw Object.assign(new Error("Apple credential is required"), {
      statusCode: 400,
      code: "APPLE_CREDENTIAL_REQUIRED",
    });
  }

  const parts = token.split(".");
  if (parts.length !== 3) {
    throw Object.assign(new Error("Invalid Apple credential"), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_INVALID",
    });
  }

  const header = decodeJwtSegment(parts[0]);
  const payload = decodeJwtSegment(parts[1]);
  if (!header || !payload || header.alg !== "RS256") {
    throw Object.assign(new Error("Invalid Apple credential"), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_INVALID",
    });
  }

  const keys = await fetchAppleJwks();
  const key = keys.find((candidate) => String(candidate?.kid || "") === String(header.kid || ""));
  if (!key || !verifyAppleJwtSignature({ token, header, jwk: key })) {
    appleJwksCache = { keys: [], expiresAt: 0 };
    throw Object.assign(new Error("Could not verify Apple credential"), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_INVALID",
    });
  }

  const issuer = String(payload.iss || "").trim();
  if (issuer !== APPLE_ISSUER) {
    throw Object.assign(new Error("Apple credential issuer is invalid"), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_INVALID",
    });
  }

  const allowedAudiences = getAppleAllowedAudiences();
  const tokenAudiences = Array.isArray(payload.aud) ? payload.aud : [payload.aud];
  const audienceAllowed = tokenAudiences.some((audience) => allowedAudiences.has(String(audience || "").trim()));
  if (!audienceAllowed) {
    throw Object.assign(new Error("Apple account is not allowed for this app."), {
      statusCode: 403,
      code: "APPLE_AUDIENCE_NOT_ALLOWED",
    });
  }

  const nowSeconds = Math.floor(Date.now() / 1000);
  const exp = Number(payload.exp || 0);
  if (!Number.isFinite(exp) || exp <= nowSeconds - 60) {
    throw Object.assign(new Error("Apple credential expired. Please sign in again."), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_EXPIRED",
    });
  }

  const appleUserId = String(payload.sub || "").trim();
  if (!appleUserId) {
    throw Object.assign(new Error("Apple credential did not include a user id."), {
      statusCode: 401,
      code: "APPLE_CREDENTIAL_INVALID",
    });
  }

  const normalizedEmail = normalizeEmail(payload.email);
  const emailVerified = payload.email_verified === true || String(payload.email_verified || "").toLowerCase() === "true";
  if (normalizedEmail && !emailVerified) {
    throw Object.assign(new Error("Apple email is not verified."), {
      statusCode: 403,
      code: "APPLE_EMAIL_NOT_VERIFIED",
    });
  }

  return {
    appleUserId,
    email: normalizedEmail,
    emailVerified,
    isPrivateEmail: payload.is_private_email === true || String(payload.is_private_email || "").toLowerCase() === "true",
  };
}

function normalizePhone(phone) {
  if (!phone) return null;
  const trimmed = String(phone).trim();
  if (!trimmed) return null;
  const hasPlus = trimmed.startsWith("+");
  const digits = trimmed.replace(/[^\d]/g, "");
  if (digits.length < 9 || digits.length > 15) return null;
  return hasPlus ? `+${digits}` : digits;
}

function normalizeChurchProfileText(value, maxLen = 180) {
  return String(value == null ? "" : value).trim().slice(0, maxLen);
}

async function syncUpcomingAutoCreatedChurchServices(churchId, serviceSchedule) {
  if (!churchId || !Array.isArray(serviceSchedule) || !serviceSchedule.length) return;
  try {
    await db.none(
      `
      with configured as (
        select
          left(item ->> 'serviceName', 120) as service_name,
          (item ->> 'dayOfWeek')::int as day_of_week,
          item ->> 'startTime' as start_time,
          greatest(15, least(360, (item ->> 'durationMinutes')::int)) as duration_minutes,
          coalesce(nullif(item ->> 'timezone', ''), 'Africa/Johannesburg') as timezone,
          count(*) over (
            partition by lower(item ->> 'serviceName'), (item ->> 'dayOfWeek')::int
          ) as matching_name_day_count
        from jsonb_array_elements($2::jsonb) item
      )
      update church_services s
      set
        starts_at = ((s.service_date::text || ' ' || configured.start_time)::timestamp at time zone configured.timezone),
        ends_at = (
          ((s.service_date::text || ' ' || configured.start_time)::timestamp
            + (configured.duration_minutes * interval '1 minute')) at time zone configured.timezone
        ),
        notes = 'Auto-created from the church weekly service schedule',
        updated_at = now()
      from configured
      where s.church_id = $1
        and s.service_date >= (now() at time zone configured.timezone)::date
        and extract(dow from s.service_date)::int = configured.day_of_week
        and lower(s.service_name) = lower(configured.service_name)
        and configured.matching_name_day_count = 1
        and s.notes like 'Auto-created%'
        and not exists (select 1 from church_checkins ci where ci.service_id = s.id)
        and not exists (select 1 from church_apologies ap where ap.service_id = s.id)
      `,
      [churchId, JSON.stringify(serviceSchedule)]
    );
  } catch (err) {
    console.warn("[church/service-schedule] upcoming service sync skipped", err?.message || err);
  }
}

async function ensureRequiredChurchFunds(churchId) {
  const normalizedChurchId = String(churchId || "").trim();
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

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function parseOptionalBooleanInput(value) {
  if (typeof value === "undefined" || value === null || value === "") return null;
  if (typeof value === "boolean") return value;
  if (typeof value === "number") {
    if (value === 1) return true;
    if (value === 0) return false;
    return null;
  }
  const token = String(value || "")
    .trim()
    .toLowerCase();
  if (!token) return null;
  if (["1", "true", "yes", "on"].includes(token)) return true;
  if (["0", "false", "no", "off"].includes(token)) return false;
  return null;
}

function normalizeUpperToken(value) {
  return String(value || "")
    .trim()
    .toUpperCase()
    .replace(/\s+/g, "");
}

function normalizeChurchMemberBaptismStatus(value, fallback = "UNKNOWN") {
  const normalizedFallback = CHURCH_MEMBER_BAPTISM_STATUSES.has(normalizeUpperToken(fallback))
    ? normalizeUpperToken(fallback)
    : "UNKNOWN";
  const key = normalizeUpperToken(value);
  if (!key) return normalizedFallback;
  if (["YES", "Y", "TRUE", "1", "BAPTISED", "BAPTIZED"].includes(key)) return "YES";
  if (["NO", "N", "FALSE", "0", "NOTBAPTISED", "NOTBAPTIZED"].includes(key)) return "NO";
  if (["UNKNOWN", "UNK", "PENDING", "NA", "N/A"].includes(key)) return "UNKNOWN";
  return normalizedFallback;
}

const PROFILE_PHOTO_DATA_URL_MAX_BYTES = 1024 * 1024;
const PROFILE_PHOTO_DATA_URL_ALLOWED_TYPES = new Set(["image/jpeg", "image/png", "image/webp"]);

function normalizeProfilePhotoDataUrl(value) {
  if (typeof value === "undefined") return undefined;
  if (value === null || String(value).trim() === "") return null;
  const raw = String(value || "").trim();
  const match = raw.match(/^data:(image\/(?:jpeg|png|webp));base64,([a-z0-9+/=\s]+)$/i);
  if (!match) return null;
  const mimeType = String(match[1] || "").trim().toLowerCase();
  if (!PROFILE_PHOTO_DATA_URL_ALLOWED_TYPES.has(mimeType)) return null;
  const base64 = String(match[2] || "").replace(/\s+/g, "");
  const padding = base64.endsWith("==") ? 2 : base64.endsWith("=") ? 1 : 0;
  const estimatedBytes = Math.max(0, Math.floor((base64.length * 3) / 4) - padding);
  if (!estimatedBytes || estimatedBytes > PROFILE_PHOTO_DATA_URL_MAX_BYTES) return null;
  const decoded = Buffer.from(base64, "base64");
  if (decoded.toString("base64").replace(/=+$/g, "") !== base64.replace(/=+$/g, "")) return null;
  return `data:${mimeType};base64,${base64}`;
}

function parseIntEnv(name, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const n = Number(process.env[name]);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

function parseCsvEnv(value) {
  return String(value || "")
    .split(",")
    .map((entry) => String(entry || "").trim())
    .filter(Boolean);
}

function getGoogleAllowedClientIds() {
  const envValues = [
    process.env.GOOGLE_OAUTH_ALLOWED_CLIENT_IDS,
    process.env.GOOGLE_OAUTH_CLIENT_IDS,
    process.env.GOOGLE_OAUTH_IOS_CLIENT_ID,
    process.env.GOOGLE_OAUTH_ANDROID_CLIENT_ID,
    process.env.GOOGLE_OAUTH_WEB_CLIENT_ID,
    process.env.GOOGLE_OAUTH_CLIENT_ID,
    process.env.GOOGLE_CLIENT_ID,
  ];
  const ids = new Set();
  for (const raw of envValues) {
    for (const entry of parseCsvEnv(raw)) ids.add(entry);
  }
  return ids;
}

const authIdentifierWindowMs = parseIntEnv("AUTH_IDENTIFIER_WINDOW_MS", 15 * 60 * 1000, {
  min: 1000,
  max: 24 * 60 * 60 * 1000,
});
const authIdentifierMaxFailures = parseIntEnv("AUTH_IDENTIFIER_MAX_FAILURES", 8, { min: 3, max: 50 });
const authIdentifierLockMs = parseIntEnv("AUTH_IDENTIFIER_LOCK_MS", 15 * 60 * 1000, {
  min: 1000,
  max: 24 * 60 * 60 * 1000,
});
const authIdentifierCacheMax = parseIntEnv("AUTH_IDENTIFIER_CACHE_MAX", 20000, { min: 1000, max: 500000 });
const googleVerifyTimeoutMs = parseIntEnv("GOOGLE_TOKEN_VERIFY_TIMEOUT_MS", 7000, { min: 1000, max: 20000 });
const authIdentifierDbFallbackWarnOnce = { emitted: false };
const authIdentifierAttempts = new Map();
let authIdentifierAttemptsDbAvailablePromise = null;

function normalizeLoginIdentifierKey(normalizedPhone, normalizedEmail, normalizedUsername = null) {
  if (normalizedEmail) return `email:${normalizedEmail}`;
  if (normalizedPhone) return `phone:${normalizedPhone}`;
  if (normalizedUsername) return `username:${normalizedUsername}`;
  return "";
}

function pruneAuthIdentifierAttempts(now = Date.now()) {
  for (const [key, value] of authIdentifierAttempts.entries()) {
    if (!value || Number(value.expiresAt || 0) <= now) {
      authIdentifierAttempts.delete(key);
    }
  }
  if (authIdentifierAttempts.size <= authIdentifierCacheMax) return;
  const overflow = authIdentifierAttempts.size - authIdentifierCacheMax;
  let removed = 0;
  for (const key of authIdentifierAttempts.keys()) {
    authIdentifierAttempts.delete(key);
    removed += 1;
    if (removed >= overflow) break;
  }
}

function getAuthIdentifierAttemptStateInMemory(identifierKey, now = Date.now()) {
  if (!identifierKey) return { locked: false, retryAfterSeconds: 0 };
  const state = authIdentifierAttempts.get(identifierKey);
  if (!state) return { locked: false, retryAfterSeconds: 0 };
  if (Number(state.expiresAt || 0) <= now) {
    authIdentifierAttempts.delete(identifierKey);
    return { locked: false, retryAfterSeconds: 0 };
  }
  const lockedUntil = Number(state.lockedUntil || 0);
  if (lockedUntil > now) {
    return {
      locked: true,
      retryAfterSeconds: Math.max(1, Math.ceil((lockedUntil - now) / 1000)),
    };
  }
  return { locked: false, retryAfterSeconds: 0 };
}

function registerAuthIdentifierFailureInMemory(identifierKey, now = Date.now()) {
  if (!identifierKey) return;
  let state = authIdentifierAttempts.get(identifierKey);
  const firstFailureAt = Number(state?.firstFailureAt || 0);
  if (!state || firstFailureAt <= 0 || now - firstFailureAt >= authIdentifierWindowMs) {
    state = {
      firstFailureAt: now,
      failureCount: 0,
      lockedUntil: 0,
      expiresAt: now + authIdentifierWindowMs,
    };
  }

  state.failureCount = Number(state.failureCount || 0) + 1;
  if (state.failureCount >= authIdentifierMaxFailures) {
    state.lockedUntil = now + authIdentifierLockMs;
  }
  state.expiresAt = Math.max(now + authIdentifierWindowMs, Number(state.lockedUntil || 0));
  authIdentifierAttempts.set(identifierKey, state);
  pruneAuthIdentifierAttempts(now);
}

function clearAuthIdentifierFailuresInMemory(identifierKey) {
  if (!identifierKey) return;
  authIdentifierAttempts.delete(identifierKey);
}

async function supportsAuthIdentifierAttemptsTable() {
  if (!authIdentifierAttemptsDbAvailablePromise) {
    authIdentifierAttemptsDbAvailablePromise = (async () => {
      try {
        const row = await db.oneOrNone(
          `select to_regclass('public.auth_identifier_attempts') is not null as available`
        );
        return row?.available === true;
      } catch (err) {
        if (!isRecoverableSqlError(err)) throw err;
        return false;
      }
    })();
  }
  return authIdentifierAttemptsDbAvailablePromise;
}

function warnAuthIdentifierDbFallback(err) {
  if (authIdentifierDbFallbackWarnOnce.emitted) return;
  authIdentifierDbFallbackWarnOnce.emitted = true;
  console.warn(
    "[auth/login] auth_identifier_attempts table unavailable, falling back to in-memory lock cache",
    err?.message || err
  );
}

async function getAuthIdentifierAttemptStateDb(identifierKey, now = Date.now()) {
  const nowIso = new Date(now).toISOString();
  const row = await db.oneOrNone(
    `
    select
      failure_count as "failureCount",
      locked_until as "lockedUntil",
      expires_at as "expiresAt"
    from auth_identifier_attempts
    where identifier_key = $1
    limit 1
    `,
    [identifierKey]
  );
  if (!row) return { locked: false, retryAfterSeconds: 0 };

  const expiresAtMs = row?.expiresAt ? new Date(row.expiresAt).getTime() : 0;
  if (!Number.isFinite(expiresAtMs) || expiresAtMs <= now) {
    await db.none("delete from auth_identifier_attempts where identifier_key = $1", [identifierKey]);
    return { locked: false, retryAfterSeconds: 0 };
  }

  const lockedUntilMs = row?.lockedUntil ? new Date(row.lockedUntil).getTime() : 0;
  if (Number.isFinite(lockedUntilMs) && lockedUntilMs > now) {
    return {
      locked: true,
      retryAfterSeconds: Math.max(1, Math.ceil((lockedUntilMs - now) / 1000)),
    };
  }

  // Extend TTL while identifier stays in use; this keeps cleanup practical for hot keys.
  await db.none(
    `
    update auth_identifier_attempts
    set expires_at = greatest(expires_at, $2::timestamptz + ($3::bigint * interval '1 millisecond'))
    where identifier_key = $1
    `,
    [identifierKey, nowIso, authIdentifierWindowMs]
  );

  return { locked: false, retryAfterSeconds: 0 };
}

async function registerAuthIdentifierFailureDb(identifierKey, now = Date.now()) {
  const nowIso = new Date(now).toISOString();
  const windowExpiryIso = new Date(now + authIdentifierWindowMs).toISOString();
  const lockExpiryIso = new Date(now + authIdentifierLockMs).toISOString();

  await db.none(
    `
    insert into auth_identifier_attempts (
      identifier_key,
      failure_count,
      first_failure_at,
      locked_until,
      expires_at,
      updated_at,
      created_at
    )
    values (
      $1,
      1,
      $2::timestamptz,
      null,
      $3::timestamptz,
      $2::timestamptz,
      $2::timestamptz
    )
    on conflict (identifier_key) do update
    set
      failure_count = case
        when auth_identifier_attempts.expires_at <= $2::timestamptz then 1
        else auth_identifier_attempts.failure_count + 1
      end,
      first_failure_at = case
        when auth_identifier_attempts.expires_at <= $2::timestamptz then $2::timestamptz
        else auth_identifier_attempts.first_failure_at
      end,
      locked_until = case
        when (
          case
            when auth_identifier_attempts.expires_at <= $2::timestamptz then 1
            else auth_identifier_attempts.failure_count + 1
          end
        ) >= $4::int
        then $5::timestamptz
        else auth_identifier_attempts.locked_until
      end,
      expires_at = greatest(
        case
          when auth_identifier_attempts.expires_at <= $2::timestamptz then $3::timestamptz
          else auth_identifier_attempts.expires_at
        end,
        case
          when (
            case
              when auth_identifier_attempts.expires_at <= $2::timestamptz then 1
              else auth_identifier_attempts.failure_count + 1
            end
          ) >= $4::int
          then $5::timestamptz
          else $3::timestamptz
        end
      ),
      updated_at = $2::timestamptz
    `,
    [identifierKey, nowIso, windowExpiryIso, authIdentifierMaxFailures, lockExpiryIso]
  );

  // Opportunistic cleanup of stale rows.
  if (Math.random() < 0.01) {
    await db.none(
      `
      delete from auth_identifier_attempts
      where ctid in (
        select ctid
        from auth_identifier_attempts
        where expires_at < now()
        limit 100
      )
      `
    ).catch(() => {});
  }
}

async function clearAuthIdentifierFailuresDb(identifierKey) {
  await db.none("delete from auth_identifier_attempts where identifier_key = $1", [identifierKey]);
}

async function getAuthIdentifierAttemptState(identifierKey, now = Date.now()) {
  if (!identifierKey) return { locked: false, retryAfterSeconds: 0 };
  try {
    if (await supportsAuthIdentifierAttemptsTable()) {
      return await getAuthIdentifierAttemptStateDb(identifierKey, now);
    }
  } catch (err) {
    warnAuthIdentifierDbFallback(err);
  }
  return getAuthIdentifierAttemptStateInMemory(identifierKey, now);
}

async function registerAuthIdentifierFailure(identifierKey, now = Date.now()) {
  if (!identifierKey) return;
  try {
    if (await supportsAuthIdentifierAttemptsTable()) {
      await registerAuthIdentifierFailureDb(identifierKey, now);
      return;
    }
  } catch (err) {
    warnAuthIdentifierDbFallback(err);
  }
  registerAuthIdentifierFailureInMemory(identifierKey, now);
}

async function clearAuthIdentifierFailures(identifierKey) {
  if (!identifierKey) return;
  try {
    if (await supportsAuthIdentifierAttemptsTable()) {
      await clearAuthIdentifierFailuresDb(identifierKey);
      return;
    }
  } catch (err) {
    warnAuthIdentifierDbFallback(err);
  }
  clearAuthIdentifierFailuresInMemory(identifierKey);
}

function normalizeDateOfBirth(value) {
  if (!value) return null;
  const raw = String(value).trim();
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

function normalizeProfileText(value, maxLen = 255) {
  if (typeof value === "undefined" || value === null) return null;
  const normalized = String(value).trim();
  if (!normalized) return null;
  return normalized.slice(0, maxLen);
}

function normalizeProfilePhone(value, maxLen = 40) {
  const normalized = normalizePhone(value);
  if (!normalized) return null;
  return normalized.slice(0, maxLen);
}

async function getLegalDocumentVersion(docKey) {
  const key = String(docKey || "").trim().toLowerCase();
  if (!key) return null;
  try {
    const row = await db.oneOrNone(`select version from legal_documents where doc_key = $1`, [key]);
    const version = row?.version;
    return Number.isFinite(Number(version)) ? Number(version) : null;
  } catch (err) {
    if (err?.code === "42P01") return null; // not migrated yet
    throw err;
  }
}

function serializeDateOfBirth(value) {
  if (!value) return null;

  if (value instanceof Date && Number.isFinite(value.getTime())) {
    return value.toISOString().slice(0, 10);
  }

  const raw = String(value).trim();
  if (!raw) return null;
  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) return raw;

  const normalized = normalizeDateOfBirth(raw);
  if (normalized) return normalized;

  const parsed = new Date(raw);
  if (!Number.isFinite(parsed.getTime())) return null;
  return parsed.toISOString().slice(0, 10);
}

function isAdminRole(role) {
  const normalizedRole = String(role || "").trim().toLowerCase();
  return (
    normalizedRole === "admin" ||
    normalizedRole === "super" ||
    normalizedRole === "accountant" ||
    normalizedRole === "finance" ||
    normalizedRole === "pastor" ||
    normalizedRole === "kids_team" ||
    normalizedRole === "connect_group_leader" ||
    normalizedRole === "comms" ||
    normalizedRole === "volunteer" ||
    normalizedRole === "usher" ||
    normalizedRole === "teacher" ||
    normalizedRole === "secretary"
  );
}

function requiresAdminTwoFactor(role) {
  const normalizedRole = String(role || "").toLowerCase();
  return normalizedRole === "admin" || normalizedRole === "super";
}

// Options the church sets in the beta Admin tab (Settings › Giving, Branding); the app reads them from here.
function churchOptionsFromSettings(settings = {}) {
  const palettes = new Set(["churpay-teal", "soweto-sunset", "highveld", "jozi-market", "black-white"]);
  return {
    quickAmounts: Array.isArray(settings?.quickAmounts) && settings.quickAmounts.length ? settings.quickAmounts.map(Number) : [50, 100, 200, 500],
    guestGiving: settings?.guestGiving !== false,
    anonymousGiving: settings?.anonymousGiving !== false,
    illustrationPalette: "churpay-teal", // founder 2026-11-11: every church is Churpay teal
    loginShortcuts: Array.isArray(settings?.loginShortcuts) && settings.loginShortcuts.length ? settings.loginShortcuts : ["give", "scan", "apologies", "checkin", "prayer"],
    kioskLanguage: ["en", "zu", "st"].includes(String(settings?.kioskLanguage || "")) ? settings.kioskLanguage : "en",
  };
}

function toChurchProfile(row) {
  if (!row) return null;
  const organizationId = row.id || null;
  return {
    id: organizationId,
    organizationId,
    name: row.name || null,
    organizationName: row.name || null,
    joinCode: row.join_code || row.joinCode || null,
    logoUrl: row.logo_url || row.logoUrl || null,
    churchLogoUrl: row.logo_url || row.logoUrl || null,
    addressLine1: row.address_line1 || row.addressLine1 || null,
    addressLine2: row.address_line2 || row.addressLine2 || null,
    city: row.city || null,
    province: row.province || null,
    postalCode: row.postal_code || row.postalCode || null,
    country: row.country || null,
    contactName: row.contact_name || row.contactName || null,
    contactPhone: row.contact_phone || row.contactPhone || null,
    contactEmail: row.contact_email || row.contactEmail || null,
    pastorFullName: row.pastor_full_name || row.pastorFullName || null,
    pastorPhone: row.pastor_phone || row.pastorPhone || null,
    pastorEmail: row.pastor_email || row.pastorEmail || null,
    serviceSchedule: normalizeChurchServiceSchedule(
      row.admin_portal_settings?.serviceSchedule || row.adminPortalSettings?.serviceSchedule || []
    ),
    ...churchOptionsFromSettings(row.admin_portal_settings || row.adminPortalSettings || {}),
    active: row.active !== false,
    createdAt: row.created_at || null,
  };
}

function toOrganizationPayload(row) {
  const organization = toChurchProfile(row);
  return {
    church: organization,
    organization,
  };
}

function toProfile(row) {
  if (!row) return null;
  const savedPaymentMethods = Array.isArray(row.savedPaymentMethods || row.saved_payment_methods)
    ? (row.savedPaymentMethods || row.saved_payment_methods)
    : [];
  const organizationId = row.organization_id || row.organizationId || row.church_id || row.churchId || null;
  const dob = serializeDateOfBirth(row.date_of_birth || row.dateOfBirth || null);
  const termsAcceptedAt = row.terms_accepted_at || row.termsAcceptedAt || null;
  const cookieConsentAt = row.cookie_consent_at || row.cookieConsentAt || null;
  const hasLegalColumns =
    Object.prototype.hasOwnProperty.call(row, "terms_accepted_at") ||
    Object.prototype.hasOwnProperty.call(row, "termsAcceptedAt") ||
    Object.prototype.hasOwnProperty.call(row, "cookie_consent_at") ||
    Object.prototype.hasOwnProperty.call(row, "cookieConsentAt");
  const paystackAuthorizationCode = String(row.paystack_authorization_code || row.paystackAuthorizationCode || "").trim();
  const payfastToken = String(row.payfast_adhoc_token || "").trim();
  const token = paystackAuthorizationCode || payfastToken;
  const accountType = normalizeAccountType(row.account_type || row.accountType);
  const deviceMode = normalizeDeviceMode(row.device_mode || row.deviceMode);
  const capabilities = buildAccountCapabilities({
    ...row,
    account_type: accountType,
    device_mode: deviceMode,
  });
  return {
    id: row.id,
    fullName: row.full_name || row.fullName || row.name || null,
    phone: row.phone,
    email: row.email,
    username: row.username || null,
    role: row.role,
    churchId: row.church_id || row.churchId || organizationId || null,
    organizationId: organizationId || null,
    churchName: row.church_name || null,
    churchContactPhone: row.church_contact_phone || row.churchContactPhone || null,
    organizationName: row.organization_name || row.organizationName || row.church_name || null,
    churchJoinCode: row.church_join_code || row.churchJoinCode || row.join_code || row.joinCode || null,
    joinCode: row.church_join_code || row.churchJoinCode || row.join_code || row.joinCode || null,
    churchLogoUrl: row.church_logo_url || row.churchLogoUrl || row.logo_url || row.logoUrl || null,
    organizationLogoUrl: row.church_logo_url || row.churchLogoUrl || row.logo_url || row.logoUrl || null,
    dateOfBirth: dob,
    addressLine1: row.address_line1 || row.addressLine1 || null,
    addressLine2: row.address_line2 || row.addressLine2 || null,
    suburb: row.suburb || null,
    city: row.city || null,
    province: row.province || null,
    postalCode: row.postal_code || row.postalCode || null,
    country: row.country || null,
    alternatePhone: row.alternate_phone || row.alternatePhone || null,
    whatsappNumber: row.whatsapp_number || row.whatsappNumber || null,
    occupation: row.occupation || null,
    emergencyContactName: row.emergency_contact_name || row.emergencyContactName || null,
    emergencyContactPhone: row.emergency_contact_phone || row.emergencyContactPhone || null,
    emergencyContactRelation: row.emergency_contact_relation || row.emergencyContactRelation || null,
    profilePhotoDataUrl: row.profile_photo_data_url || row.profilePhotoDataUrl || null,
    consentData: row.consent_data === true || row.consentData === true,
    consentContact: row.consent_contact === true || row.consentContact === true,
    consentUpdatedAt: row.consent_updated_at || row.consentUpdatedAt || null,
    baptismStatus: normalizeChurchMemberBaptismStatus(row.baptism_status || row.baptismStatus, "UNKNOWN"),
    termsAcceptedAt,
    cookieConsentAt,
    legalAcceptanceRequired: hasLegalColumns ? !(termsAcceptedAt && cookieConsentAt) : false,
    hasSavedCard: savedPaymentMethods.length > 0 || (Boolean(token) && !(row.paystack_authorization_code ? row.paystack_authorization_revoked_at : row.payfast_adhoc_token_revoked_at)),
    savedPaymentMethods,
    savedCards: savedPaymentMethods,
    savedCardBrand: savedPaymentMethods[0]?.cardBrand || row.paystack_card_brand || row.paystackCardBrand || null,
    savedCardLast4: savedPaymentMethods[0]?.cardLast4 || row.paystack_card_last4 || row.paystackCardLast4 || null,
    paystackCardBrand: row.paystack_card_brand || row.paystackCardBrand || null,
    paystackCardLast4: row.paystack_card_last4 || row.paystackCardLast4 || null,
    accountType: accountType || null,
    deviceMode: deviceMode || null,
    appleUserId: row.apple_user_id || row.appleUserId || null,
    deletedAt: row.deleted_at || row.deletedAt || null,
    capabilities,
  };
}

function isRecoverableSqlError(err) {
  return err?.code === "42P01" || err?.code === "42703" || err?.code === "42P18" || err?.code === "42P10";
}

function isUniqueViolation(err) {
  return err?.code === "23505";
}

function internalErrorPayload(err) {
  const payload = { error: "Internal server error" };
  if (process.env.NODE_ENV !== "production") {
    payload.detail = err?.message || String(err);
  }
  return payload;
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
    error: "Admin sign-in two-factor delivery is temporarily unavailable. Please contact support.",
    code: "TWO_FACTOR_DELIVERY_FAILED",
  };
  if (process.env.NODE_ENV !== "production") {
    payload.detail = err?.message || String(err);
  }
  return payload;
}

function twoFactorResponsePayload(challenge) {
  return {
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
  };
}

let membersColumnsPromise = null;
let churchMemberProfilesColumnsPromise = null;
const MEMBER_EMAIL_VERIFICATION_COLUMNS = [
  "email_verified",
  "email_verified_at",
  "email_verification_token_hash",
  "email_verification_code_hash",
  "email_verification_expires_at",
  "email_verification_sent_at",
];
const MEMBER_PROFILE_CLAIM_COLUMNS = ["profile_claimed_at", "profile_claim_source"];
const MEMBER_PASSWORD_RESET_COLUMNS = [
  "password_reset_token_hash",
  "password_reset_code_hash",
  "password_reset_expires_at",
  "password_reset_sent_at",
  "password_reset_used_at",
];
const MEMBER_ACTIVITY_COLUMNS = ["last_active_at"];
const MEMBER_APPLE_AUTH_COLUMNS = ["apple_user_id"];
const MEMBER_ACCOUNT_DELETION_COLUMNS = ["deleted_at"];

function normalizeAuthRow(row, source) {
  if (!row) return null;
  return {
    id: row.id,
    full_name: row.full_name || row.name || null,
    phone: row.phone || null,
    email: row.email || null,
    username: row.username || null,
    role: row.role || "member",
    church_id: row.church_id || null,
    date_of_birth: row.date_of_birth || null,
    password_hash: row.password_hash || null,
    password: row.password || null,
    account_type: row.account_type || row.accountType || null,
    device_mode: row.device_mode || row.deviceMode || null,
    apple_user_id: row.apple_user_id || row.appleUserId || null,
    deleted_at: row.deleted_at || row.deletedAt || null,
    profile_claimed_at: row.profile_claimed_at || null,
    profile_claim_source: row.profile_claim_source || null,
    terms_accepted_at: row.terms_accepted_at || null,
    cookie_consent_at: row.cookie_consent_at || null,
    last_active_at: row.last_active_at || null,
    auth_source: source,
  };
}

async function findAuthMember({ normalizedPhone, normalizedEmail, normalizedUsername = null }) {
  try {
    const row = await db.oneOrNone(
      `select id, full_name, phone, email, username, role, church_id, password_hash, account_type, device_mode
       from members
       where (coalesce($1::text, '') <> '' and phone::text = $1::text)
          or (coalesce($2::text, '') <> '' and lower(email::text) = lower($2::text))
          or (coalesce($3::text, '') <> '' and account_type = 'DEVICE' and lower(username::text) = lower($3::text))
       order by
         case
           when lower(coalesce(role, 'member')) in (
             'admin','super','accountant','finance','pastor','kids_team','connect_group_leader','comms','volunteer','usher','teacher','prayer_team_lead','secretary'
           ) then 0
           else 1
         end,
         id desc
       limit 1`,
      [normalizedPhone, normalizedEmail, normalizedUsername]
    );
    if (row) return normalizeAuthRow(row, "members");
  } catch (err) {
    if (err?.code === "42703") {
      const row = await db.oneOrNone(
        `select id, full_name, phone, email, role, church_id, password_hash
         from members
         where (coalesce($1::text, '') <> '' and phone::text = $1::text)
            or (coalesce($2::text, '') <> '' and lower(email::text) = lower($2::text))
         order by
           case
             when lower(coalesce(role, 'member')) in (
               'admin','super','accountant','finance','pastor','kids_team','connect_group_leader','comms','volunteer','usher','teacher','prayer_team_lead','secretary'
             ) then 0
             else 1
           end,
           id desc
         limit 1`,
        [normalizedPhone, normalizedEmail]
      );
      if (row) return normalizeAuthRow(row, "members");
    }
    if (!isRecoverableSqlError(err)) throw err;
  }

  // A person's other number or other email (kept when two records of one person are merged, or set by the office)
  // signs in to the same account. Only when exactly one person has it: never a guess between two.
  if (normalizedPhone || normalizedEmail) {
    try {
      const digits = String(normalizedPhone || "").replace(/\D/g, "").slice(-9);
      const rows = await db.manyOrNone(
        `select m.id, m.full_name, m.phone, m.email, m.username, m.role, m.church_id, m.password_hash, m.account_type, m.device_mode
         from church_member_profiles p
         join members m on m.id = p.member_pk and m.church_id = p.church_id
         where m.deleted_at is null and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
           and (
             (length($1::text) = 9 and right(regexp_replace(coalesce(p.alternate_phone, ''), '[^0-9]+', '', 'g'), 9) = $1::text)
             or (coalesce($2::text, '') <> '' and lower(coalesce(p.alternate_email, '')) = lower($2::text))
           )
         limit 2`,
        [digits, normalizedEmail]
      );
      if (rows.length === 1) return normalizeAuthRow(rows[0], "members");
    } catch (err) {
      if (!isRecoverableSqlError(err) && err?.code !== "42703") throw err;
    }
  }

  // the old users table: production has none, and asking for it logged a schema error on every unknown sign-in
  if (!(normalizedPhone || normalizedEmail) || !(await legacyUsersTableExists())) return null;

  if (normalizedPhone) {
    try {
      const row = await db.oneOrNone("select * from users where phone=$1 limit 1", [normalizedPhone]);
      if (row) return normalizeAuthRow(row, "users");
    } catch (err) {
      if (!isRecoverableSqlError(err)) throw err;
    }
  }

  if (normalizedEmail) {
    try {
      const row = await db.oneOrNone("select * from users where lower(email)=lower($1) limit 1", [normalizedEmail]);
      if (row) return normalizeAuthRow(row, "users");
    } catch (err) {
      if (!isRecoverableSqlError(err)) throw err;
    }
  }

  return null;
}

let legacyUsersTable = null;
function legacyUsersTableExists() {
  if (!legacyUsersTable) {
    legacyUsersTable = db.oneOrNone("select to_regclass('public.users') is not null as ok")
      .then((row) => row?.ok === true)
      .catch(() => { legacyUsersTable = null; return false; });
  }
  return legacyUsersTable;
}

async function findAuthMemberByAppleUserId(appleUserId) {
  const normalizedAppleUserId = String(appleUserId || "").trim();
  if (!normalizedAppleUserId) return null;

  let columns = new Set();
  try {
    columns = await getMembersTableColumns();
  } catch (_err) {
    return null;
  }
  if (!columns.has("apple_user_id")) return null;

  const deletedFilter = columns.has("deleted_at") ? "and deleted_at is null" : "";
  const selectDeletedAt = columns.has("deleted_at") ? ", deleted_at" : "";
  const row = await db.oneOrNone(
    `select id, full_name, phone, email, role, church_id, password_hash, account_type, device_mode, apple_user_id${selectDeletedAt}
     from members
     where apple_user_id = $1
       ${deletedFilter}
     limit 1`,
    [normalizedAppleUserId]
  );
  return row ? normalizeAuthRow(row, "members") : null;
}

async function attachAppleUserIdToMember(memberId, appleUserId) {
  const normalizedMemberId = String(memberId || "").trim();
  const normalizedAppleUserId = String(appleUserId || "").trim();
  if (!normalizedMemberId || !normalizedAppleUserId) return false;

  try {
    if (!(await supportsAppleMemberAuth())) return false;
  } catch (_err) {
    return false;
  }

  const columns = await getMembersTableColumns();
  const deletedFilter = columns.has("deleted_at") ? "and deleted_at is null" : "";
  const existing = await db.oneOrNone(
    `select id from members where apple_user_id=$1 and id<>$2 ${deletedFilter} limit 1`,
    [normalizedAppleUserId, normalizedMemberId]
  );
  if (existing) {
    throw Object.assign(new Error("This Apple account is already linked to another ChurPay account."), {
      statusCode: 409,
      code: "APPLE_ACCOUNT_LINKED",
    });
  }

  await db.none(
    `update members
     set apple_user_id=$1, updated_at=now()
     where id=$2
       and (apple_user_id is null or apple_user_id = '' or apple_user_id = $1)`,
    [normalizedAppleUserId, normalizedMemberId]
  );
  return true;
}

async function checkPassword(member, plainPassword) {
  if (!member || typeof plainPassword !== "string" || !plainPassword) return false;

  if (typeof member.password_hash === "string" && member.password_hash) {
    const match = await bcrypt.compare(plainPassword, member.password_hash).catch(() => false);
    if (match) return true;
  }

  // Backwards compatibility for legacy users table that may store plain text passwords.
  if (member.auth_source === "users" && typeof member.password === "string" && member.password) {
    const bcryptMatch = await bcrypt.compare(plainPassword, member.password).catch(() => false);
    if (bcryptMatch) return true;
    return member.password === plainPassword;
  }

  return false;
}

async function listPublicTableColumns(tableName) {
  const rows = await db.any(
    `select column_name
     from information_schema.columns
     where table_schema = 'public' and table_name = $1::text`,
    [tableName]
  );
  return new Set(rows.map((r) => r.column_name));
}

async function getMembersTableColumns() {
  if (!membersColumnsPromise) {
    membersColumnsPromise = listPublicTableColumns("members").catch((err) => {
      membersColumnsPromise = null;
      throw err;
    });
  }
  return membersColumnsPromise;
}

async function getChurchMemberProfilesTableColumns() {
  if (!churchMemberProfilesColumnsPromise) {
    churchMemberProfilesColumnsPromise = listPublicTableColumns("church_member_profiles").catch((err) => {
      churchMemberProfilesColumnsPromise = null;
      throw err;
    });
  }
  return churchMemberProfilesColumnsPromise;
}

async function supportsMemberEmailVerification() {
  const columns = await getMembersTableColumns();
  return MEMBER_EMAIL_VERIFICATION_COLUMNS.every((name) => columns.has(name));
}

async function supportsMemberPasswordReset() {
  const columns = await getMembersTableColumns();
  return MEMBER_PASSWORD_RESET_COLUMNS.every((name) => columns.has(name));
}

async function supportsMemberActivityTracking() {
  const columns = await getMembersTableColumns();
  return MEMBER_ACTIVITY_COLUMNS.every((name) => columns.has(name));
}

async function supportsAppleMemberAuth() {
  const columns = await getMembersTableColumns();
  return MEMBER_APPLE_AUTH_COLUMNS.every((name) => columns.has(name));
}

async function supportsMemberAccountDeletionStatus() {
  const columns = await getMembersTableColumns();
  return MEMBER_ACCOUNT_DELETION_COLUMNS.every((name) => columns.has(name));
}

async function supportsMemberProfileClaiming() {
  const columns = await getMembersTableColumns();
  return MEMBER_PROFILE_CLAIM_COLUMNS.every((name) => columns.has(name));
}

function canClaimMemberProfile(memberRow) {
  if (!memberRow) return false;
  if (String(memberRow.role || "").trim().toLowerCase() !== "member") return false;
  if (String(memberRow.account_type || memberRow.accountType || "").trim().toUpperCase() === "DEVICE") return true;
  if (!String(memberRow.password_hash || memberRow.password || "").trim()) return true;
  if (!memberRow.profile_claimed_at) return true;
  const claimSource = String(memberRow.profile_claim_source || memberRow.profileClaimSource || "").trim().toUpperCase();
  const hasPersonalLoginHistory = !!(memberRow.terms_accepted_at || memberRow.cookie_consent_at || memberRow.last_active_at);
  if (!hasPersonalLoginHistory && !["CLAIMED", "SELF_REGISTERED", "GOOGLE", "APPLE"].includes(claimSource)) return true;
  return false;
}

// A sign-up may take over the record the church already has for that phone or email. But a family often shares one
// phone: a daughter signing up with her mother's number must not be handed the mother's record under her own name
// (founder 2026-11-24, after Faith Tabernacle's move: "what will happen when people register themselves on the app
// when we have their details" → "fix it"). The typed name has to be the record's person: the same first name
// (titles left out, a short form such as Thandi for Thandiwe counts), or the record's first name anywhere in what
// was typed (surname first). Nothing typed, or no name on the record: no way to tell, so the old behaviour stands.
const NAME_TITLES = /^(dr|mr|mrs|ms|miss|mnr|mev|prof|pastor|ps|pst|rev|reverend|bishop|apostle|prophet|prophetess|evangelist|elder|deacon|deaconess|bro|brother|sis|sister|mama|baba)$/;
export function signUpNameFitsRecord(typedName, recordName) {
  const words = (x) => String(x || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]+/g, " ").trim().split(" ").filter((w) => w && !NAME_TITLES.test(w));
  const typed = words(typedName), record = words(recordName);
  if (!typed.length || !record.length) return true;
  const a = typed[0], b = record[0];
  if (a === b) return true;
  if (a.length >= 3 && b.length >= 3 && (a.startsWith(b) || b.startsWith(a))) return true;
  if (b.length === 1 || a.length === 1) return a[0] === b[0] && typed[typed.length - 1] === record[record.length - 1]; // "S Dlamini"
  return typed.includes(b) || record.includes(a);
}
export const SIGN_UP_SOMEONE_ELSES_RECORD = (churchName) =>
  `This phone number or email is on another person's record at ${churchName || "this church"}. Sign up with your own number or email, or ask the church office to add it to your record.`;

async function touchMemberLastActive(memberId) {
  const id = String(memberId || "").trim();
  if (!id) return false;

  try {
    if (!(await supportsMemberActivityTracking())) return false;
  } catch (_err) {
    return false;
  }

  try {
    await db.none(`update members set last_active_at = now() where id = $1`, [id]);
    return true;
  } catch (_err) {
    return false;
  }
}

async function markMemberEmailVerified(memberId) {
  const id = String(memberId || "").trim();
  if (!id) return false;

  try {
    if (!(await supportsMemberEmailVerification())) return false;
  } catch (_err) {
    return false;
  }

  try {
    await db.none(
      `
      update members
      set
        email_verified = true,
        email_verified_at = coalesce(email_verified_at, now()),
        email_verification_token_hash = null,
        email_verification_code_hash = null,
        email_verification_expires_at = null,
        email_verification_sent_at = now(),
        updated_at = now()
      where id = $1
      `,
      [id]
    );
    return true;
  } catch (err) {
    if (!isRecoverableSqlError(err)) throw err;
    return false;
  }
}

async function verifyGoogleIdToken(idToken) {
  const rawToken = String(idToken || "").trim();
  if (!rawToken) {
    throw Object.assign(new Error("Google credential is required"), {
      statusCode: 400,
      code: "GOOGLE_CREDENTIAL_REQUIRED",
    });
  }

  const allowedClientIds = getGoogleAllowedClientIds();
  if (!allowedClientIds.size) {
    throw Object.assign(
      new Error("Google sign-in is not configured. Set GOOGLE_OAUTH_WEB_CLIENT_ID on the API."),
      {
        statusCode: 503,
        code: "GOOGLE_AUTH_NOT_CONFIGURED",
      }
    );
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), googleVerifyTimeoutMs);
  let response = null;
  let payload = null;
  try {
    response = await fetch(`${GOOGLE_TOKENINFO_URL}?id_token=${encodeURIComponent(rawToken)}`, {
      method: "GET",
      headers: { Accept: "application/json" },
      signal: controller.signal,
    });
    const raw = await response.text().catch(() => "");
    payload = raw ? JSON.parse(raw) : null;
  } catch (err) {
    if (err?.name === "AbortError") {
      throw Object.assign(new Error("Google token verification timed out. Please retry."), {
        statusCode: 503,
        code: "GOOGLE_AUTH_TIMEOUT",
      });
    }
    throw Object.assign(new Error("Could not verify Google credential right now."), {
      statusCode: 503,
      code: "GOOGLE_AUTH_UNAVAILABLE",
    });
  } finally {
    clearTimeout(timer);
  }

  if (!response?.ok || !payload) {
    throw Object.assign(new Error(payload?.error_description || payload?.error || "Invalid Google credential"), {
      statusCode: 401,
      code: "GOOGLE_AUTH_INVALID_TOKEN",
    });
  }

  const audience = String(payload?.aud || "").trim();
  if (!audience || !allowedClientIds.has(audience)) {
    throw Object.assign(new Error("Google account is not allowed for this app."), {
      statusCode: 401,
      code: "GOOGLE_AUTH_AUDIENCE_MISMATCH",
    });
  }

  const email = normalizeEmail(payload?.email);
  if (!email) {
    throw Object.assign(new Error("Google account email is missing."), {
      statusCode: 400,
      code: "GOOGLE_AUTH_EMAIL_MISSING",
    });
  }

  const emailVerifiedRaw = payload?.email_verified ?? payload?.verified_email;
  const emailVerified =
    emailVerifiedRaw === true ||
    emailVerifiedRaw === 1 ||
    String(emailVerifiedRaw || "")
      .trim()
      .toLowerCase() === "true";
  if (!emailVerified) {
    throw Object.assign(new Error("Google email is not verified."), {
      statusCode: 401,
      code: "GOOGLE_AUTH_EMAIL_NOT_VERIFIED",
    });
  }

  const expiresAtMs = Number(payload?.exp) * 1000;
  if (Number.isFinite(expiresAtMs) && expiresAtMs <= Date.now() - 60 * 1000) {
    throw Object.assign(new Error("Google credential expired. Please sign in again."), {
      statusCode: 401,
      code: "GOOGLE_AUTH_TOKEN_EXPIRED",
    });
  }

  const fullName =
    normalizeProfileText(payload?.name, 140) ||
    normalizeProfileText(payload?.given_name, 140) ||
    normalizeProfileText(email.split("@")[0], 140) ||
    "Member";

  return {
    email,
    fullName,
    subject: normalizeProfileText(payload?.sub, 96),
    audience,
  };
}

function normalizePublicApiBase() {
  const base = String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function memberVerificationLink(identifier, token) {
  const base = normalizePublicApiBase();
  return `${base}/api/auth/verify-email?identifier=${encodeURIComponent(String(identifier || "").trim())}&token=${encodeURIComponent(token)}`;
}

async function issueMemberEmailVerification(member) {
  const memberId = member?.id;
  const recipientEmail = normalizeEmail(member?.email);
  if (!memberId || !recipientEmail) {
    return {
      verificationRequired: false,
      delivery: { ok: false, provider: "none" },
      expiresAt: null,
    };
  }

  if (!(await supportsMemberEmailVerification())) {
    throw new Error("Email verification upgrade in progress. Please retry shortly.");
  }

  const challenge = createVerificationChallenge();
  await db.none(
    `
    update members
    set
      email_verified = false,
      email_verified_at = null,
      email_verification_token_hash = $2,
      email_verification_code_hash = $3,
      email_verification_expires_at = $4,
      email_verification_sent_at = now(),
      email_verification_attempts = 0,
      updated_at = now()
    where id = $1
    `,
    [memberId, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
  );

  const verifyLink = memberVerificationLink(recipientEmail, challenge.token);
  const email = buildBrandedCodeEmail({
    subject: "Verify your Churpay email",
    recipientName: member?.full_name || "there",
    headline: "Verify Your Email",
    intro: "Use this code to verify your Churpay account.",
    code: challenge.code,
    expiresAt: challenge.expiresAt.toISOString(),
    statusPill: "Verification",
    details: [["Email", recipientEmail]],
    notes: ["This verification code can only be used once."],
    actionLabel: "Verify Email",
    actionUrl: verifyLink,
    webBaseUrl: normalizePublicApiBase(),
  });

  const delivery = await sendEmail({ to: recipientEmail, ...email });

  return {
    verificationRequired: true,
    delivery,
    expiresAt: challenge.expiresAt.toISOString(),
  };
}

async function issueMemberPasswordReset(member) {
  const memberId = member?.id;
  const recipientEmail = normalizeEmail(member?.email);
  if (!memberId || !recipientEmail) {
    return { ok: false, skipped: true, provider: "none", expiresAt: null };
  }

  if (!(await supportsMemberPasswordReset())) {
    throw new Error("Password reset upgrade in progress. Please retry shortly.");
  }

  const challenge = createVerificationChallenge();
  await db.none(
    `
    update members
    set
      password_reset_token_hash = $2,
      password_reset_code_hash = $3,
      password_reset_expires_at = $4,
      password_reset_sent_at = now(),
      password_reset_used_at = null,
      password_reset_attempts = 0,
      updated_at = now()
    where id = $1
    `,
    [memberId, challenge.tokenHash, challenge.codeHash, challenge.expiresAt]
  );

  const email = buildBrandedCodeEmail({
    subject: "Reset your Churpay password",
    recipientName: member?.full_name || "there",
    headline: "Reset Your Password",
    intro: "Use this code in the app to reset your password.",
    code: challenge.code,
    expiresAt: challenge.expiresAt.toISOString(),
    statusPill: "Password Reset",
    details: [["Email", recipientEmail]],
    notes: ["If you did not request this reset, you can ignore this email."],
    // no button: the person types the code in the app they already have open. "Open Churpay" pointed at an address
    // with no page and answered "404" (founder 2026-12-01: "do we need for every email as it confuses people")
    webBaseUrl: normalizePublicApiBase(),
  });

  const delivery = await sendEmail({ to: recipientEmail, ...email });
  return { ok: true, provider: delivery?.provider || "log", expiresAt: challenge.expiresAt.toISOString() };
}

async function getMemberVerificationRow(memberId) {
  return db.oneOrNone(
    `
    select
      id,
      full_name,
      phone,
      email,
      role,
      church_id,
      coalesce(email_verified, false) as email_verified,
      email_verified_at,
      email_verification_token_hash,
      email_verification_code_hash,
      email_verification_expires_at
    from members
    where id = $1
    `,
    [memberId]
  );
}

async function resolveMemberForVerification(identifierOrEmail, explicitEmail) {
  const identifier = normalizeEmail(explicitEmail) || normalizeEmail(identifierOrEmail);
  const phone = normalizePhone(identifierOrEmail && !String(identifierOrEmail).includes("@") ? identifierOrEmail : null);
  const row = await findAuthMember({ normalizedPhone: phone, normalizedEmail: identifier });
  if (!row || row.auth_source !== "members") return null;
  return getMemberVerificationRow(row.id);
}

async function consumeMemberEmailVerification(member, codeOk, tokenOk) {
  return db.oneOrNone(
    `update members set email_verified=true, email_verified_at=now(),
       email_verification_token_hash=null, email_verification_code_hash=null,
       email_verification_expires_at=null, email_verification_sent_at=now(), updated_at=now()
     where id=$1 and email_verified is not true and email_verification_expires_at>now()
       and (($2::text is not null and email_verification_code_hash=$2)
         or ($3::text is not null and email_verification_token_hash=$3))
     returning id,full_name,phone,email,role,church_id,session_version`,
    [member.id, codeOk ? member.email_verification_code_hash : null, tokenOk ? member.email_verification_token_hash : null]
  );
}

async function insertLegacyUser({ full_name, normalizedPhone, normalizedEmail, password_hash, church_id = null, normalizedDateOfBirth = null }) {
  const columns = await listPublicTableColumns("users");
  if (!columns.size) return null;

  const insertCols = [];
  const placeholders = [];
  const params = [];
  const add = (col, value) => {
    insertCols.push(col);
    params.push(value);
    placeholders.push(`$${params.length}`);
  };

  if (columns.has("full_name")) add("full_name", full_name);
  else if (columns.has("name")) add("name", full_name);

  if (columns.has("phone")) add("phone", normalizedPhone);
  if (columns.has("email")) add("email", normalizedEmail);
  if (columns.has("role")) add("role", "member");

  if (columns.has("password_hash")) add("password_hash", password_hash);
  else if (columns.has("password")) add("password", password_hash);
  else throw new Error("users table has no password/password_hash column");

  if (church_id && columns.has("church_id")) add("church_id", church_id);
  if (normalizedDateOfBirth && columns.has("date_of_birth")) add("date_of_birth", normalizedDateOfBirth);

  if (!insertCols.length) throw new Error("users table has no compatible columns for register");

  let inserted = null;
  if (columns.has("id")) {
    inserted = await db.one(
      `insert into users (${insertCols.join(", ")})
       values (${placeholders.join(", ")})
       returning *`,
      params
    );
  } else {
    await db.none(
      `insert into users (${insertCols.join(", ")})
       values (${placeholders.join(", ")})`,
      params
    );
    inserted = await db.oneOrNone(
      `select * from users
       where (coalesce($1::text, '') <> '' and phone::text = $1::text)
          or (coalesce($2::text, '') <> '' and lower(email::text) = lower($2::text))
       limit 1`,
      [normalizedPhone, normalizedEmail]
    );
  }

  return normalizeAuthRow(inserted, "users");
}

async function createAuthMember({
  full_name,
  normalizedPhone,
  normalizedEmail,
  password_hash,
  church_id = null,
  normalizedDateOfBirth = null,
  termsAcceptedAt = null,
  termsVersion = null,
  cookieConsentAt = null,
  cookieConsentVersion = null,
  appleUserId = null,
  profileClaimSource = "SELF_REGISTERED",
}) {
  try {
    if (church_id) {
      await assertChurchCanAddMember(db, church_id);
    }
    const columns = await getMembersTableColumns();
    const insertColumns = ["full_name", "phone", "email", "password_hash", "role", "church_id"];
    const values = [full_name, normalizedPhone, normalizedEmail, password_hash, "member", church_id];
    if (normalizedDateOfBirth && columns.has("date_of_birth")) {
      insertColumns.push("date_of_birth");
      values.push(normalizedDateOfBirth);
    }
    if (termsAcceptedAt && columns.has("terms_accepted_at")) {
      insertColumns.push("terms_accepted_at");
      values.push(termsAcceptedAt);
    }
    if (termsVersion && columns.has("terms_version")) {
      insertColumns.push("terms_version");
      values.push(Number(termsVersion));
    }
    if (cookieConsentAt && columns.has("cookie_consent_at")) {
      insertColumns.push("cookie_consent_at");
      values.push(cookieConsentAt);
    }
    if (cookieConsentVersion && columns.has("cookie_consent_version")) {
      insertColumns.push("cookie_consent_version");
      values.push(Number(cookieConsentVersion));
    }
    if (appleUserId && columns.has("apple_user_id")) {
      insertColumns.push("apple_user_id");
      values.push(String(appleUserId).trim());
    }
    if (columns.has("profile_claimed_at")) {
      insertColumns.push("profile_claimed_at");
      values.push(new Date());
    }
    if (columns.has("profile_claim_source")) {
      insertColumns.push("profile_claim_source");
      values.push(String(profileClaimSource || "SELF_REGISTERED").trim().toUpperCase());
    }

    const placeholders = values.map((_, index) => `$${index + 1}`);
    const row = await db.one(
      `insert into members (${insertColumns.join(", ")})
       values (${placeholders.join(", ")})
       returning id, full_name, phone, email, role, church_id${columns.has("apple_user_id") ? ", apple_user_id" : ""}${columns.has("date_of_birth") ? ", date_of_birth" : ""}`,
      values
    );
    return normalizeAuthRow(row, "members");
  } catch (err) {
    if (!isRecoverableSqlError(err)) throw err;
  }

  try {
    return await insertLegacyUser({ full_name, normalizedPhone, normalizedEmail, password_hash, church_id, normalizedDateOfBirth });
  } catch (err) {
    if (!isRecoverableSqlError(err)) throw err;
    return null;
  }
}

async function findChurchMemberForRegister({ churchId, normalizedPhone, normalizedEmail }) {
  const scopedChurchId = String(churchId || "").trim();
  if (!scopedChurchId) return { member: null, conflict: false, reason: null };
  if (!normalizedPhone && !normalizedEmail) return { member: null, conflict: false, reason: null };

  const columns = await getMembersTableColumns();
  const rowDateOfBirth = columns.has("date_of_birth")
    ? "date_of_birth"
    : "null::date as date_of_birth";
  const rowProfileClaimedAt = columns.has("profile_claimed_at")
    ? "profile_claimed_at"
    : "null::timestamptz as profile_claimed_at";
  const rowProfileClaimSource = columns.has("profile_claim_source")
    ? "profile_claim_source"
    : "null::text as profile_claim_source";
  const rowTermsAcceptedAt = columns.has("terms_accepted_at")
    ? "terms_accepted_at"
    : "null::timestamptz as terms_accepted_at";
  const rowCookieConsentAt = columns.has("cookie_consent_at")
    ? "cookie_consent_at"
    : "null::timestamptz as cookie_consent_at";
  const rowLastActiveAt = columns.has("last_active_at")
    ? "last_active_at"
    : "null::timestamptz as last_active_at";

  const rows = await db.manyOrNone(
    `
    select
      id,
      full_name,
      phone,
      email,
      role,
      church_id,
      password_hash,
      ${rowDateOfBirth},
      ${rowProfileClaimedAt},
      ${rowProfileClaimSource},
      ${rowTermsAcceptedAt},
      ${rowCookieConsentAt},
      ${rowLastActiveAt}
    from members
    where church_id = $1
      and (
        (coalesce($2::text, '') <> '' and phone::text = $2::text)
        or (coalesce($3::text, '') <> '' and lower(email::text) = lower($3::text))
      )
    order by updated_at desc nulls last, created_at desc nulls last, id desc
    `,
    [scopedChurchId, normalizedPhone || null, normalizedEmail || null]
  );

  if (!rows.length) return { member: null, conflict: false, reason: null };

  const phoneLower = String(normalizedPhone || "")
    .trim()
    .toLowerCase();
  const emailLower = String(normalizedEmail || "")
    .trim()
    .toLowerCase();

  const bothMatch =
    phoneLower && emailLower
      ? rows.find((row) => {
          const rowPhone = String(row?.phone || "")
            .trim()
            .toLowerCase();
          const rowEmail = String(row?.email || "")
            .trim()
            .toLowerCase();
          return rowPhone === phoneLower && rowEmail === emailLower;
        })
      : null;

  if (bothMatch) {
    return { member: normalizeAuthRow(bothMatch, "members"), conflict: false, reason: null };
  }

  if (rows.length === 1) {
    return { member: normalizeAuthRow(rows[0], "members"), conflict: false, reason: null };
  }

  return {
    member: null,
    conflict: true,
    reason: "Phone/email matches different member profiles in this church. Contact your church admin.",
  };
}

async function claimExistingChurchMemberFromRegister({
  churchId,
  memberId,
  fullName,
  normalizedPhone,
  normalizedEmail,
  passwordHash,
  normalizedDateOfBirth = null,
  termsAcceptedAt = null,
  termsVersion = null,
  cookieConsentAt = null,
  cookieConsentVersion = null,
  appleUserId = null,
  profileClaimSource = "CLAIMED",
}) {
  const scopedChurchId = String(churchId || "").trim();
  const scopedMemberId = String(memberId || "").trim();
  if (!scopedChurchId || !scopedMemberId) throw new Error("Invalid member claim payload");
  if (!passwordHash) throw new Error("Missing password hash for claim flow");

  const columns = await getMembersTableColumns();
  const updates = [];
  const params = [];
  let idx = 1;

  updates.push(`full_name = $${idx++}`);
  params.push(fullName);

  updates.push(`phone = $${idx++}`);
  params.push(normalizedPhone || null);

  updates.push(`email = $${idx++}`);
  params.push(normalizedEmail || null);

  updates.push(`password_hash = $${idx++}`);
  params.push(passwordHash);

  if (normalizedDateOfBirth && columns.has("date_of_birth")) {
    updates.push(`date_of_birth = $${idx++}`);
    params.push(normalizedDateOfBirth);
  }

  if (termsAcceptedAt && columns.has("terms_accepted_at")) {
    updates.push(`terms_accepted_at = $${idx++}`);
    params.push(termsAcceptedAt);
  }

  if (termsVersion && columns.has("terms_version")) {
    updates.push(`terms_version = $${idx++}`);
    params.push(Number(termsVersion));
  }

  if (cookieConsentAt && columns.has("cookie_consent_at")) {
    updates.push(`cookie_consent_at = $${idx++}`);
    params.push(cookieConsentAt);
  }

  if (cookieConsentVersion && columns.has("cookie_consent_version")) {
    updates.push(`cookie_consent_version = $${idx++}`);
    params.push(Number(cookieConsentVersion));
  }

  if (appleUserId && columns.has("apple_user_id")) {
    updates.push(`apple_user_id = $${idx++}`);
    params.push(String(appleUserId).trim());
  }

  if (columns.has("profile_claimed_at")) {
    updates.push(`profile_claimed_at = $${idx++}`);
    params.push(new Date());
  }

  if (columns.has("profile_claim_source")) {
    updates.push(`profile_claim_source = $${idx++}`);
    params.push(String(profileClaimSource || "CLAIMED").trim().toUpperCase());
  }

  updates.push("updated_at = now()");

  const returnDateOfBirth = columns.has("date_of_birth")
    ? "date_of_birth"
    : "null::date as date_of_birth";
  const returnProfileClaimedAt = columns.has("profile_claimed_at")
    ? "profile_claimed_at"
    : "null::timestamptz as profile_claimed_at";
  const returnProfileClaimSource = columns.has("profile_claim_source")
    ? "profile_claim_source"
    : "null::text as profile_claim_source";

  params.push(scopedMemberId);
  const memberIdParam = idx++;
  params.push(scopedChurchId);
  const churchIdParam = idx++;

  const row = await db.oneOrNone(
    `
    update members
    set ${updates.join(", ")}
    where id = $${memberIdParam}
      and church_id = $${churchIdParam}
    returning
      id,
      full_name,
      phone,
      email,
      role,
      church_id,
      password_hash,
      ${columns.has("apple_user_id") ? "apple_user_id," : ""}
      ${returnDateOfBirth},
      ${returnProfileClaimedAt},
      ${returnProfileClaimSource}
    `,
    params
  );

  if (!row) {
    throw new Error("Claimable member profile no longer exists.");
  }

  return normalizeAuthRow(row, "members");
}

function normalizeRegisterProfileInput(body = {}) {
  const hasConsentContactInput = Object.prototype.hasOwnProperty.call(body || {}, "consentContact");
  const hasConsentDataInput = Object.prototype.hasOwnProperty.call(body || {}, "consentData");
  const hasBaptismStatusInput =
    Object.prototype.hasOwnProperty.call(body || {}, "baptismStatus") ||
    Object.prototype.hasOwnProperty.call(body || {}, "baptized") ||
    Object.prototype.hasOwnProperty.call(body || {}, "baptised");
  const hasProfilePhotoInput =
    Object.prototype.hasOwnProperty.call(body || {}, "profilePhotoDataUrl") ||
    Object.prototype.hasOwnProperty.call(body || {}, "profilePhoto") ||
    Object.prototype.hasOwnProperty.call(body || {}, "avatarDataUrl") ||
    Object.prototype.hasOwnProperty.call(body || {}, "photoDataUrl");
  return {
    addressLine1: normalizeProfileText(body?.addressLine1, 180),
    addressLine2: normalizeProfileText(body?.addressLine2, 180),
    suburb: normalizeProfileText(body?.suburb, 120),
    city: normalizeProfileText(body?.city ?? body?.town, 120),
    province: normalizeProfileText(body?.province ?? body?.state, 120),
    postalCode: normalizeProfileText(body?.postalCode ?? body?.postcode ?? body?.zipCode ?? body?.zip, 40),
    country: normalizeProfileText(body?.country, 120),
    alternatePhone: normalizeProfilePhone(body?.alternatePhone ?? body?.altPhone, 40),
    whatsappNumber: normalizeProfilePhone(body?.whatsappNumber ?? body?.whatsAppNumber ?? body?.whatsapp, 40),
    occupation: normalizeProfileText(body?.occupation, 120),
    emergencyContactName: normalizeProfileText(body?.emergencyContactName ?? body?.emergencyName, 140),
    emergencyContactPhone: normalizeProfilePhone(body?.emergencyContactPhone ?? body?.emergencyPhone, 40),
    emergencyContactRelation: normalizeProfileText(body?.emergencyContactRelation ?? body?.emergencyRelation, 60),
    profilePhotoDataUrl: normalizeProfilePhotoDataUrl(
      body?.profilePhotoDataUrl ?? body?.profilePhoto ?? body?.avatarDataUrl ?? body?.photoDataUrl
    ),
    hasProfilePhotoInput,
    consentData: hasConsentDataInput ? parseOptionalBooleanInput(body?.consentData) : null,
    consentContact: hasConsentContactInput ? parseOptionalBooleanInput(body?.consentContact) : null,
    baptismStatus: hasBaptismStatusInput
      ? normalizeChurchMemberBaptismStatus(body?.baptismStatus ?? body?.baptized ?? body?.baptised, "UNKNOWN")
      : null,
  };
}

function normalizeProfileTagArray(value, { maxItems = 30, maxLen = 60 } = {}) {
  const source = Array.isArray(value)
    ? value
    : String(value || "")
        .split(",")
        .map((item) => item.trim());
  const out = [];
  const seen = new Set();
  for (const raw of source) {
    const item = String(raw || "").trim().slice(0, maxLen);
    if (!item) continue;
    const key = item.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(item);
    if (out.length >= maxItems) break;
  }
  return out;
}

function promoteMemberProfileTags(existingTags) {
  const current = normalizeProfileTagArray(existingTags || []);
  const out = [];
  const seen = new Set();
  for (const tag of current) {
    const key = String(tag || "").trim().toLowerCase();
    if (!key || VISITOR_PROFILE_TAG_KEYS.has(key)) continue;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(String(tag).trim());
  }
  if (!seen.has("member")) out.unshift("member");
  return out.slice(0, 30);
}

async function promoteChurchMemberProfileTagAfterRegister({ churchId, memberId } = {}) {
  const scopedChurchId = String(churchId || "").trim();
  const scopedMemberId = String(memberId || "").trim();
  if (!scopedChurchId || !scopedMemberId) return false;

  const columns = await getChurchMemberProfilesTableColumns();
  if (!columns.has("ministry_tags")) return false;

  const current = await db.oneOrNone(
    `
    select ministry_tags as "ministryTags"
    from church_member_profiles
    where church_id = $1 and member_pk = $2
    limit 1
    `,
    [scopedChurchId, scopedMemberId]
  );
  if (!current) return false;

  const promoted = promoteMemberProfileTags(current?.ministryTags || []);
  await db.none(
    `
    update church_member_profiles
    set
      ministry_tags = $3::jsonb,
      updated_at = now()
    where church_id = $1 and member_pk = $2
    `,
    [scopedChurchId, scopedMemberId, JSON.stringify(promoted)]
  );
  return true;
}

async function upsertChurchMemberProfileFromRegister({
  churchId,
  memberId,
  actorMemberId = null,
  profileInput = {},
}) {
  const scopedChurchId = String(churchId || "").trim();
  const scopedMemberId = String(memberId || "").trim();
  const scopedActorId = String(actorMemberId || "").trim() || scopedMemberId;
  if (!scopedChurchId || !scopedMemberId) return { upserted: false, reason: "missing_context" };

  const columns = await getChurchMemberProfilesTableColumns();
  if (!columns.size || !columns.has("church_id") || !columns.has("member_pk")) {
    return { upserted: false, reason: "profiles_table_unavailable" };
  }

  const normalized = normalizeRegisterProfileInput(profileInput || {});
  const registerDate = new Date().toISOString().slice(0, 10);
  const consentTouched = typeof normalized.consentData === "boolean" || typeof normalized.consentContact === "boolean";

  const fieldValues = [
    { column: "member_id", value: scopedMemberId },
    { column: "join_date", value: registerDate },
    { column: "address_line1", value: normalized.addressLine1 },
    { column: "address_line2", value: normalized.addressLine2 },
    { column: "suburb", value: normalized.suburb },
    { column: "city", value: normalized.city },
    { column: "province", value: normalized.province },
    { column: "postal_code", value: normalized.postalCode },
    { column: "country", value: normalized.country },
    { column: "alternate_phone", value: normalized.alternatePhone },
    { column: "whatsapp_number", value: normalized.whatsappNumber },
    { column: "occupation", value: normalized.occupation },
    { column: "emergency_contact_name", value: normalized.emergencyContactName },
    { column: "emergency_contact_phone", value: normalized.emergencyContactPhone },
    { column: "emergency_contact_relation", value: normalized.emergencyContactRelation },
    { column: "profile_photo_data_url", value: normalized.profilePhotoDataUrl },
    { column: "consent_data", value: normalized.consentData },
    { column: "consent_contact", value: normalized.consentContact },
    { column: "consent_updated_at", value: consentTouched ? new Date().toISOString() : null },
    { column: "baptism_status", value: normalized.baptismStatus },
    { column: "created_by", value: scopedActorId },
    { column: "updated_by", value: scopedActorId },
  ];
  const preserveDefaultWhenMissingColumns = new Set([
    "consent_data",
    "consent_contact",
    "consent_updated_at",
    "baptism_status",
  ]);

  const insertColumns = ["church_id", "member_pk"];
  const values = [scopedChurchId, scopedMemberId];
  for (const entry of fieldValues) {
    if (!columns.has(entry.column)) continue;
    if (preserveDefaultWhenMissingColumns.has(entry.column) && (entry.value === null || typeof entry.value === "undefined")) {
      continue;
    }
    insertColumns.push(entry.column);
    values.push(entry.value ?? null);
  }

  const placeholders = values.map((_, index) => `$${index + 1}`).join(", ");
  const updates = [];
  const keepExistingIfPresentColumns = ["member_id", "join_date"];
  for (const entry of fieldValues) {
    if (!columns.has(entry.column)) continue;
    if (preserveDefaultWhenMissingColumns.has(entry.column) && (entry.value === null || typeof entry.value === "undefined")) {
      continue;
    }
    if (entry.column === "created_by") continue;
    if (entry.column === "updated_by") {
      updates.push(`${entry.column} = coalesce(excluded.${entry.column}, church_member_profiles.${entry.column})`);
      continue;
    }
    if (keepExistingIfPresentColumns.includes(entry.column)) {
      updates.push(`${entry.column} = coalesce(church_member_profiles.${entry.column}, excluded.${entry.column})`);
      continue;
    }
    updates.push(`${entry.column} = coalesce(excluded.${entry.column}, church_member_profiles.${entry.column})`);
  }

  if (columns.has("updated_at")) updates.push("updated_at = now()");
  if (!updates.length) return { upserted: false, reason: "no_mutable_columns" };

  const upsertSql = `
    insert into church_member_profiles (${insertColumns.join(", ")})
    values (${placeholders})
    on conflict (church_id, member_pk) do update set
      ${updates.join(", ")}
  `;

  try {
    await db.none(upsertSql, values);
  } catch (err) {
    // Some older environments have the table but are missing the unique constraint
    // required for ON CONFLICT (church_id, member_pk). Fall back to a manual
    // select-then-insert/update path so profile saves do not hard-fail.
    if (err?.code !== "42P10") throw err;

    const existing = await db.oneOrNone(
      `
      select 1
      from church_member_profiles
      where church_id = $1 and member_pk = $2
      limit 1
      `,
      [scopedChurchId, scopedMemberId]
    );

    if (!existing) {
      await db.none(
        `
        insert into church_member_profiles (${insertColumns.join(", ")})
        values (${placeholders})
        `,
        values
      );
      return { upserted: true, fallback: "insert" };
    }

    const manualUpdates = [];
    const manualParams = [scopedChurchId, scopedMemberId];
    let manualIdx = 3;
    for (const entry of fieldValues) {
      if (!columns.has(entry.column)) continue;
      if (preserveDefaultWhenMissingColumns.has(entry.column) && (entry.value === null || typeof entry.value === "undefined")) {
        continue;
      }
      if (entry.column === "created_by") continue;
      const paramRef = `$${manualIdx++}`;
      manualParams.push(entry.value ?? null);
      if (entry.column === "updated_by") {
        manualUpdates.push(`${entry.column} = coalesce(${paramRef}, ${entry.column})`);
        continue;
      }
      if (keepExistingIfPresentColumns.includes(entry.column)) {
        manualUpdates.push(`${entry.column} = coalesce(${entry.column}, ${paramRef})`);
        continue;
      }
      manualUpdates.push(`${entry.column} = coalesce(${paramRef}, ${entry.column})`);
    }
    if (columns.has("updated_at")) manualUpdates.push("updated_at = now()");
    if (manualUpdates.length) {
      await db.none(
        `
        update church_member_profiles
        set ${manualUpdates.join(", ")}
        where church_id = $1 and member_pk = $2
        `,
        manualParams
      );
    }
  }

  return { upserted: true };
}

async function fetchMember(memberId) {
  try {
    const sql = `
      select
        m.id,
        m.full_name,
        m.phone,
        m.email,
        m.username,
        m.role,
        m.church_id,
        m.apple_user_id,
        m.deleted_at,
        m.date_of_birth,
        m.terms_accepted_at,
        m.cookie_consent_at,
        m.payfast_adhoc_token,
        m.payfast_adhoc_token_revoked_at,
        m.paystack_authorization_code,
        m.paystack_authorization_revoked_at,
        m.paystack_card_brand,
        m.paystack_card_last4,
        m.account_type as "accountType",
        m.device_mode as "deviceMode",
        p.address_line1,
        p.address_line2,
        p.suburb,
        p.city,
        p.province,
        p.postal_code,
        p.country,
        p.alternate_phone,
        p.whatsapp_number,
        p.occupation,
        p.emergency_contact_name,
        p.emergency_contact_phone,
        p.emergency_contact_relation,
        p.profile_photo_data_url,
        p.consent_data,
        p.consent_contact,
        p.consent_updated_at,
        p.baptism_status,
        c.name as church_name,
        c.join_code as church_join_code,
        c.logo_url as church_logo_url,
        c.contact_phone as church_contact_phone
      from members m
      left join church_member_profiles p
        on p.church_id = m.church_id
       and p.member_pk = m.id
      left join churches c on c.id = m.church_id
      where m.id = $1
    `;
    const row = await db.one(sql, [memberId]);
    try {
      row.savedPaymentMethods = await db.manyOrNone(
        `
        select
          id,
          provider,
          card_brand as "cardBrand",
          card_last4 as "cardLast4",
          card_type as "cardType",
          card_exp_month as "cardExpMonth",
          card_exp_year as "cardExpYear",
          is_default as "isDefault",
          created_at as "createdAt",
          last_used_at as "lastUsedAt"
        from member_payment_methods
        where member_id=$1
          and provider='paystack'
          and revoked_at is null
          and coalesce(authorization_code, '') <> ''
        order by is_default desc, created_at desc
        `,
        [memberId]
      );
    } catch (methodsErr) {
      if (methodsErr?.code !== "42P01" && methodsErr?.code !== "42703") throw methodsErr;
      row.savedPaymentMethods = [];
    }
    return row;
  } catch (err) {
    // Backward compatible fallback if saved-card/profile columns aren't migrated yet.
    if (err?.code === "42703" || err?.code === "42P01") {
      const sql = `
        select m.id, m.full_name, m.phone, m.email, m.role, m.church_id, m.date_of_birth, c.name as church_name, c.join_code as church_join_code
        from members m
        left join churches c on c.id = m.church_id
        where m.id = $1
      `;
      return db.one(sql, [memberId]);
    }
    throw err;
  }
}

async function fetchChurch(churchId) {
  return db.oneOrNone(
    `select ${CHURCH_PROFILE_SELECT_COLUMNS}
     from churches
     where id = $1`,
    [churchId]
  );
}

// Demo Church is shared by every sales rep and holds no real money or people, so its admins sign in without the
// emailed code; a rep demoing alone cannot wait for a code sent to someone else's inbox. Real churches keep it.
async function isDemoChurch(churchId) {
  if (!churchId) return false;
  try {
    const row = await db.oneOrNone("select coalesce(is_demo, false) as is_demo from churches where id=$1", [churchId]);
    return row?.is_demo === true;
  } catch (err) {
    if (err?.code === "42703") return false;
    throw err;
  }
}

async function handleLogin(req, res, expectedRole = null) {
  const { phone, email, password, pin, identifier } = req.body || {};
  const rawIdentifier = String(identifier || "").trim();
  const normalizedPhone = normalizePhone(phone || (rawIdentifier && !rawIdentifier.includes("@") ? rawIdentifier : null));
  const normalizedEmail = normalizeEmail(email || (rawIdentifier && rawIdentifier.includes("@") ? rawIdentifier : null));
  const normalizedUsername = normalizeDeviceUsername(req.body?.username || rawIdentifier);
  const pwd = typeof password === "string" ? password : typeof pin === "string" ? pin : "";

  if (!normalizedPhone && !normalizedEmail && !normalizedUsername) {
    return res.status(400).json({ error: "Phone, email, or username is required" });
  }
  if (!pwd) return res.status(400).json({ error: "Password or PIN is required" });
  const identifierKey = normalizeLoginIdentifierKey(normalizedPhone, normalizedEmail, normalizedUsername);
  const lockState = await getAuthIdentifierAttemptState(identifierKey);
  if (lockState.locked) {
    res.setHeader("Retry-After", String(lockState.retryAfterSeconds));
    return res.status(429).json({
      error: "Too many login attempts for this account. Try again shortly.",
      code: "LOGIN_RATE_LIMITED",
      retryAfterSeconds: lockState.retryAfterSeconds,
    });
  }

  const row = await findAuthMember({ normalizedPhone, normalizedEmail, normalizedUsername });
  if (!row) {
    await registerAuthIdentifierFailure(identifierKey);
    return res.status(401).json({ error: "Invalid credentials" });
  }

  const match = await checkPassword(row, pwd);
  if (!match) {
    await registerAuthIdentifierFailure(identifierKey);
    return res.status(401).json({ error: "Invalid credentials" });
  }
  await clearAuthIdentifierFailures(identifierKey);

  if (row.auth_source === "members" && row.id && row.email && row.role === "member") {
    try {
      if (await supportsMemberEmailVerification()) {
        const verification = await getMemberVerificationRow(row.id);
        if (verification?.email && !verification?.email_verified) {
          return res.status(403).json({
            error: "Email verification required",
            code: "EMAIL_VERIFICATION_REQUIRED",
            email: verification.email,
          });
        }
      }
    } catch (err) {
      if (!isRecoverableSqlError(err)) throw err;
    }
  }

  // a church login (admin@thechurch…) belongs to the church: the admin portal and admin app only, never the member app,
  // and not once the church has switched it off (2026-10-14)
  if (row.auth_source === "members" && row.id) {
    const office = await db
      .oneOrNone("select account_type, login_disabled_at from members where id = $1 and account_type = 'OFFICE'", [row.id])
      .catch(() => null);
    if (office) {
      if (office.login_disabled_at) {
        return res.status(403).json({ error: "This church login has been switched off. Ask your church admin.", code: "CHURCH_LOGIN_OFF" });
      }
      if (expectedRole !== "admin") {
        return res.status(403).json({ error: "This is a church login. Sign in to the Churpay admin portal or the admin app with it.", code: "CHURCH_LOGIN_ADMIN_ONLY" });
      }
    }
  }

  if (expectedRole === "admin" && !isAdminRole(row.role)) {
    return res.status(403).json({ error: "Admin login required" });
  }
  if (expectedRole === "member" && isAdminRole(row.role)) {
    return res.status(403).json({ error: "Use admin login" });
  }

  const shouldRequireAdminTwoFactor =
    adminTwoFactorEnabled() &&
    requiresAdminTwoFactor(row.role) &&
    expectedRole !== "member" &&
    !(await isDemoChurch(row.church_id));

  if (shouldRequireAdminTwoFactor) {
    const destinationEmail = normalizeEmail(row.email);
    if (!destinationEmail) {
      return res.status(400).json({
        error: "Admin account needs an email address before two-factor sign-in can be used.",
        code: "TWO_FACTOR_EMAIL_REQUIRED",
      });
    }

    const challenge = await issueLoginTwoFactorChallenge({
      role: "admin",
      memberId: row.id,
      identifier: normalizedEmail || normalizedPhone || destinationEmail,
      email: destinationEmail,
      phone: row.phone || null,
      recipientName: row.full_name || "there",
    });

    return res.json(twoFactorResponsePayload(challenge));
  }

  if (row.auth_source === "members" && row.id) {
    await touchMemberLastActive(row.id);
  }

  const profile = toProfile(row);
  const token = await signUserToken(row);
  return res.json({ token, profile, member: profile });
}

// Exchange a member access token (typically expired) for a fresh one. Used by biometric
// unlock so a returning user is not forced to re-enter their password every 12 hours.
// The presented token's signature must be valid and issued within the refresh window;
// the member is reloaded from the database so role/church changes take effect immediately.
router.post("/refresh", async (req, res) => {
  try {
    const bearer = String(req.headers["authorization"] || "")
      .replace(/^bearer\s+/i, "")
      .trim();
    const presented = bearer || (typeof req.body?.token === "string" ? req.body.token.trim() : "");

    let payload;
    try {
      payload = verifyRefreshableUserToken(presented);
    } catch (err) {
      return res.status(401).json({
        error: "Your saved session has expired. Sign in once to continue.",
        code: err?.code || "INVALID_REFRESH_TOKEN",
      });
    }

    if (!(await loadValidSessionMember(payload, presented))) {
      return res.status(401).json({ error: "Your session has ended. Please sign in again.", code: "SESSION_REVOKED" });
    }
    const member = await fetchMember(payload.id);
    if (!member) {
      return res.status(401).json({ error: "Account not found", code: "ACCOUNT_NOT_FOUND" });
    }

    if (member.id) await touchMemberLastActive(member.id).catch(() => {});

    const profile = toProfile(member);
    const token = await signUserToken(member, { expectedSessionVersion: Number(payload.sessionVersion || 0) });
    return res.json({ token, profile, member: profile });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (err?.code === "SESSION_REVOKED") return res.status(401).json({ error: err.message, code: err.code });
    console.error("[auth/refresh]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

// Sign out: ends this one sign-in on the server. Always answers ok, so a sign-out never fails on screen.
router.post("/logout", async (req, res) => {
  try {
    const bearer = String(req.headers["authorization"] || "").replace(/^bearer\s+/i, "").trim();
    await signOutToken(bearer || (typeof req.body?.token === "string" ? req.body.token : ""));
  } catch (err) {
    console.error("[auth/logout]", err?.message || err);
  }
  return res.json({ ok: true });
});

// Ends all older sessions and returns a replacement for the device making this request.
router.post("/sessions/revoke", requireAuth, async (req, res) => {
  try {
    const member = await db.one(
      "update members set session_version=session_version+1 where id=$1 returning *", [req.user.id]
    );
    const token = await signUserToken(member);
    return res.json({ ok: true, token });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    console.error("[auth/sessions/revoke]", err?.message);
    return res.status(500).json({ error: "Could not end other sessions. Please retry." });
  }
});

router.post("/register", async (req, res) => {
  try {
    const {
      fullName,
      phone,
      email,
      emailConfirm,
      confirmEmail,
      emailConfirmation,
      password,
      joinCode,
      churchJoinCode,
      churchCode,
      dateOfBirth,
      birthDate,
      dob,
      acceptTerms,
      termsAccepted,
      acceptedTerms,
      acceptCookies,
      cookiesAccepted,
      acceptedCookies,
      cookieConsent,
    } = req.body || {};

    const rawPhoneInput = typeof phone === "string" ? phone.trim() : "";
    const rawEmailInput = typeof email === "string" ? email.trim() : "";
    const rawEmailConfirmInput =
      typeof (emailConfirm || confirmEmail || emailConfirmation) === "string"
        ? String(emailConfirm || confirmEmail || emailConfirmation).trim()
        : "";
    const requestedFullName = typeof fullName === "string" ? fullName.trim() : "";
    const normalizedPhone = normalizePhone(phone);
    const normalizedEmail = normalizeEmail(email);
    const normalizedEmailConfirm = normalizeEmail(emailConfirm || confirmEmail || emailConfirmation);
    const requestedJoinCode = normalizeJoinCode(joinCode || churchJoinCode || churchCode);
    const requestedDateOfBirth = normalizeDateOfBirth(dateOfBirth || birthDate || dob);
    const didAcceptTerms = parseBool(acceptTerms ?? termsAccepted ?? acceptedTerms, false);
    const didAcceptCookies = parseBool(
      acceptCookies ?? cookiesAccepted ?? acceptedCookies ?? cookieConsent,
      false
    );
    const registerProfileInput = normalizeRegisterProfileInput(req.body || {});
    const pwd = typeof password === "string" ? password : "";

    if (!rawPhoneInput) return res.status(400).json({ error: "Phone is required" });
    if (!normalizedPhone) return res.status(400).json({ error: "Enter a valid phone number" });
    if (!rawEmailInput) return res.status(400).json({ error: "Email is required" });
    if (!normalizedEmail) return res.status(400).json({ error: "Enter a valid email address" });
    if (!rawEmailConfirmInput) return res.status(400).json({ error: "Email confirmation is required" });
    if (!normalizedEmailConfirm) return res.status(400).json({ error: "Enter a valid confirmation email address" });
    if (normalizedEmail !== normalizedEmailConfirm) return res.status(400).json({ error: "Email addresses do not match" });
    if (!pwd || pwd.length < 6) return res.status(400).json({ error: "Password must be at least 6 characters" });
    if (requestedFullName.length > 120) return res.status(400).json({ error: "That name is too long. Use 120 characters or fewer." });
    if (!requestedJoinCode) return res.status(400).json({ error: "Join code is required" });
    if (!didAcceptTerms) return res.status(400).json({ error: "You must accept the Terms and Conditions to create an account." });
    if (!didAcceptCookies) {
      return res.status(400).json({ error: "You must accept cookie consent to create an account." });
    }

    const church = await db.oneOrNone("select id, name, join_code from churches where upper(join_code)=upper($1) limit 1", [requestedJoinCode]);
    if (!church) return res.status(404).json({ error: "Invalid join code" });

    const claimColumnsSupported = await supportsMemberProfileClaiming().catch(() => false);
    const churchMatch = await findChurchMemberForRegister({
      churchId: church.id,
      normalizedPhone,
      normalizedEmail,
    });
    if (churchMatch?.conflict) {
      return res.status(409).json({ error: churchMatch.reason || "Phone or email already registered" });
    }
    const matchedMember = churchMatch?.member || null;
    // One person, one record: a new sign-up with the same name as someone who runs this church (pastor, admin, staff)
    // is asked first whether they already have that account (founder 2026-09-30: registering his church, a pastor made
    // two accounts and his check-ins and gifts split between them). "No, I'm someone else" sends notThatPerson.
    if (!matchedMember && requestedFullName && req.body?.notThatPerson !== true) {
      const namesake = await db
        .oneOrNone(
          `select full_name, lower(coalesce(role, 'member')) as role, staff_title from members
           where church_id = $1 and deleted_at is null and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
             and lower(regexp_replace(btrim(full_name), '[[:space:]]+', ' ', 'g')) = lower(regexp_replace(btrim($2::text), '[[:space:]]+', ' ', 'g'))
             and lower(coalesce(role, 'member')) not in ('member', 'visitor', 'child')
           limit 1`,
          [church.id, requestedFullName]
        )
        .catch(() => null);
      if (namesake) {
        const word = String(namesake.staff_title || namesake.role || "").replace(/_/g, " ").toLowerCase();
        return res.status(409).json({
          error: `${church.name} already has ${word ? "a " + word + " called " : ""}${namesake.full_name} on Churpay. If that is you, sign in to that account instead of making a second one, so your giving and check-ins stay together.`,
          code: "LOOKS_LIKE_STAFF",
          person: { fullName: namesake.full_name, role: namesake.role },
        });
      }
    }
    const matchedName = String(matchedMember?.full_name || "").trim();
    // a relative's record is never handed over: see signUpNameFitsRecord
    if (matchedMember && !isAdminRole(matchedMember.role) && canClaimMemberProfile(matchedMember) && !signUpNameFitsRecord(requestedFullName, matchedName)) {
      return res.status(409).json({ error: SIGN_UP_SOMEONE_ELSES_RECORD(church.name), code: "SOMEONE_ELSES_RECORD" });
    }
    const matchedDateOfBirth = normalizeDateOfBirth(matchedMember?.date_of_birth || "");
    const resolvedFullName = requestedFullName || matchedName;
    const resolvedDateOfBirth = requestedDateOfBirth || matchedDateOfBirth;

    if (matchedMember) {
      if (!resolvedFullName) {
        return res.status(400).json({
          error: "Full name is required. Ask church staff to update your profile, then try again.",
        });
      }
      if (!resolvedDateOfBirth) {
        return res.status(400).json({
          error: "Date of birth is required to activate this profile.",
        });
      }
    } else {
      if (!requestedFullName) return res.status(400).json({ error: "Full name is required" });
      if (!requestedDateOfBirth) return res.status(400).json({ error: "Date of birth is required (DD-MM-YYYY)" });
    }

    const termsVersion = (await getLegalDocumentVersion("terms")) || 1;
    const cookieConsentVersion = (await getLegalDocumentVersion("privacy")) || termsVersion || 1;
    const password_hash = await bcrypt.hash(pwd, 10);

    let row = null;
    let claimedProfile = false;

    if (churchMatch?.member) {
      if (isAdminRole(churchMatch.member.role)) {
        return res.status(409).json({ error: "This phone/email is linked to a staff account. Use admin login." });
      }
      if (!claimColumnsSupported) {
        return res.status(409).json({ error: "Phone or email already registered" });
      }
      if (!canClaimMemberProfile(churchMatch.member)) {
        return res.status(409).json({ error: "Account already claimed. Sign in or reset your password." });
      }

      row = await claimExistingChurchMemberFromRegister({
        churchId: church.id,
        memberId: churchMatch.member.id,
        fullName: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        passwordHash: password_hash,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt: new Date(),
        termsVersion,
        cookieConsentAt: new Date(),
        cookieConsentVersion,
      });
      claimedProfile = true;
    } else {
      const existing = await findAuthMember({ normalizedPhone, normalizedEmail });
      if (existing) {
        if (normalizedPhone && existing.phone === normalizedPhone) {
          return res.status(409).json({ error: "Phone already registered" });
        }
        if (normalizedEmail && existing.email && String(existing.email).toLowerCase() === normalizedEmail) {
          return res.status(409).json({ error: "Email already registered" });
        }
        return res.status(409).json({ error: "Phone or email already registered" });
      }

      row = await createAuthMember({
        full_name: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        password_hash,
        church_id: church.id,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt: new Date(),
        termsVersion,
        cookieConsentAt: new Date(),
        cookieConsentVersion,
      });
    }

    if (!row?.id) throw new Error("Failed to create user record");

    if (row.auth_source === "members") {
      try {
        await upsertChurchMemberProfileFromRegister({
          churchId: row.church_id,
          memberId: row.id,
          actorMemberId: row.id,
          profileInput: registerProfileInput,
        });
        await promoteChurchMemberProfileTagAfterRegister({
          churchId: row.church_id,
          memberId: row.id,
        });
        // female or male, when they chose one at sign-up (founder 2026-11-23: "Sign-up: add it")
        if (normalizeMemberGender(req.body?.gender)) await saveMemberGender(db, row.church_id, row.id, req.body.gender);
      } catch (err) {
        console.warn("[auth/register] profile upsert skipped", err?.message || err);
      }
    }

    const created = row.auth_source === "members" ? await fetchMember(row.id) : row;
    const profile = toProfile(created);
    if (profile && !profile.churchName) profile.churchName = church.name || null;
    if (row.auth_source === "members") {
      const verification = await issueMemberEmailVerification(row);
      return res.status(claimedProfile ? 200 : 201).json({
        ok: true,
        claimedProfile,
        verificationRequired: true,
        verification: {
          channel: "email",
          email: normalizedEmail,
          expiresAt: verification.expiresAt,
          provider: verification.delivery?.provider || "log",
        },
        profile,
        member: profile,
      });
    }

    const token = await signUserToken(row);
    return res.status(claimedProfile ? 200 : 201).json({ token, profile, member: profile, claimedProfile });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (isMemberCapacityLimitError(err)) return sendMemberCapacityError(res, err);
    if (isUniqueViolation(err)) {
      return res.status(409).json({ error: "Phone or email already registered" });
    }
    if (String(err?.message || "").toLowerCase().includes("verification upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/register]", err?.message || err, err?.stack);
    res.status(500).json(internalErrorPayload(err));
  }
});

// Google's answer to the phone app's sign-in comes here (response_mode=form_post), and goes straight back to the app.
// Replaces Expo's auth.expo.io relay, which lost sign-ins ("Something went wrong trying to finish signing in").
// Only the app's own scheme is ever the target, and only Google's answer fields are passed on.
const GOOGLE_RETURN_APP_URL = "churpaydemo://oauth/google";
const GOOGLE_RETURN_FIELDS = ["id_token", "state", "error", "error_description"];
function googleReturnToApp(req, res) {
  const source = { ...(req.query || {}), ...(req.body || {}) };
  const qs = new URLSearchParams();
  for (const key of GOOGLE_RETURN_FIELDS) {
    const value = source[key];
    if (typeof value === "string" && value) qs.set(key, value.slice(0, 8192));
  }
  if (!qs.has("id_token") && !qs.has("error")) qs.set("error", "no_answer");
  const target = `${GOOGLE_RETURN_APP_URL}?${qs.toString()}`;
  res.set("Cache-Control", "no-store");
  res.set("Referrer-Policy", "no-referrer");
  res.status(302).set("Location", target);
  res.type("html").send(`<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Churpay</title><body style="font-family:system-ui,sans-serif;display:grid;place-items:center;min-height:90vh;margin:0"><a href="${target.replace(/&/g, "&amp;").replace(/"/g, "&quot;")}" style="font-size:18px;color:#0a8f7e">Back to Churpay</a></body>`);
}
router.post("/google/return", googleReturnToApp);
router.get("/google/return", googleReturnToApp);

router.post("/google/member", async (req, res) => {
  try {
    const mode = String(req.body?.mode || "login")
      .trim()
      .toLowerCase();
    if (!GOOGLE_MEMBER_AUTH_MODES.has(mode)) {
      return res.status(400).json({ error: "mode must be login, register, or continue" });
    }

    const googleIdentity = await verifyGoogleIdToken(req.body?.idToken);
    const normalizedEmail = normalizeEmail(googleIdentity.email);
    const rawPhoneInput = typeof req.body?.phone === "string" ? req.body.phone.trim() : "";
    const normalizedPhone = mode === "register" ? normalizePhone(req.body?.phone) : null;
    const identifierKey = normalizeLoginIdentifierKey(normalizedPhone, normalizedEmail);

    if (mode === "login") {
      const lockState = await getAuthIdentifierAttemptState(identifierKey);
      if (lockState.locked) {
        res.setHeader("Retry-After", String(lockState.retryAfterSeconds));
        return res.status(429).json({
          error: "Too many login attempts for this account. Try again shortly.",
          code: "LOGIN_RATE_LIMITED",
          retryAfterSeconds: lockState.retryAfterSeconds,
        });
      }
    }

    if (mode === "register" && rawPhoneInput && !normalizedPhone) {
      return res.status(400).json({ error: "Enter a valid phone number" });
    }

    const existing = await findAuthMember({
      normalizedPhone: mode === "register" ? normalizedPhone : null,
      normalizedEmail,
    });

    if (existing) {
      const existingEmail = normalizeEmail(existing.email);
      const existingPhone = normalizePhone(existing.phone);

      if (normalizedPhone && existingPhone === normalizedPhone && existingEmail && existingEmail !== normalizedEmail) {
        return res.status(409).json({ error: "Phone already registered" });
      }
      if (existingEmail && existingEmail !== normalizedEmail) {
        return res.status(409).json({ error: "Phone or email already registered" });
      }
      if (isAdminRole(existing.role)) {
        return res.status(403).json({ error: "Use admin login" });
      }

      if (mode === "register") {
        return res.status(409).json({
          error: "Account already exists for this Google email. Sign in instead.",
          code: "ACCOUNT_EXISTS",
          email: existingEmail || normalizedEmail || null,
        });
      }

      if (mode === "login") {
        await clearAuthIdentifierFailures(identifierKey);
      }

      if (existing.auth_source === "members" && existing.id) {
        await markMemberEmailVerified(existing.id);
        await touchMemberLastActive(existing.id);
      }

      const authRow =
        existing.auth_source === "members" && existing.id
          ? await fetchMember(existing.id).catch(() => existing)
          : existing;
      const profile = toProfile(authRow);
      const token = await signUserToken(authRow);
      return res.json({
        ok: true,
        token,
        profile,
        member: profile,
        oauthProvider: "google",
        existingAccount: true,
      });
    }

    if (mode === "login") {
      await registerAuthIdentifierFailure(identifierKey);
      return res.status(404).json({
        error: "No account found for this Google email. Create an account first.",
        code: "ACCOUNT_NOT_FOUND",
        email: normalizedEmail || null,
      });
    }

    const {
      fullName,
      joinCode,
      churchJoinCode,
      churchCode,
      dateOfBirth,
      birthDate,
      dob,
      acceptTerms,
      termsAccepted,
      acceptedTerms,
      acceptCookies,
      cookiesAccepted,
      acceptedCookies,
      cookieConsent,
    } = req.body || {};

    const requestedFullName = normalizeProfileText(fullName, 140) || googleIdentity.fullName;
    const requestedJoinCode = normalizeJoinCode(joinCode || churchJoinCode || churchCode);
    const requestedDateOfBirth = normalizeDateOfBirth(dateOfBirth || birthDate || dob);
    const didAcceptTerms = parseBool(acceptTerms ?? termsAccepted ?? acceptedTerms, false);
    const didAcceptCookies = parseBool(
      acceptCookies ?? cookiesAccepted ?? acceptedCookies ?? cookieConsent,
      false
    );
    const registerProfileInput = normalizeRegisterProfileInput(req.body || {});

    let church = null;
    let churchMatch = null;
    if (requestedJoinCode) {
      church = await db.oneOrNone(
        "select id, name, join_code from churches where upper(join_code)=upper($1) limit 1",
        [requestedJoinCode]
      );
      if (!church) return res.status(404).json({ error: "Invalid join code" });

      churchMatch = await findChurchMemberForRegister({
        churchId: church.id,
        normalizedPhone,
        normalizedEmail,
      });
      if (churchMatch?.conflict) {
        return res.status(409).json({ error: churchMatch.reason || "Phone or email already registered" });
      }
    }

    const matchedMember = churchMatch?.member || null;
    const matchedName = String(matchedMember?.full_name || "").trim();
    // a relative's record is never handed over: see signUpNameFitsRecord
    if (matchedMember && !isAdminRole(matchedMember.role) && canClaimMemberProfile(matchedMember) && !signUpNameFitsRecord(requestedFullName || googleIdentity.fullName, matchedName)) {
      return res.status(409).json({ error: SIGN_UP_SOMEONE_ELSES_RECORD(church.name), code: "SOMEONE_ELSES_RECORD" });
    }
    const matchedDateOfBirth = normalizeDateOfBirth(matchedMember?.date_of_birth || "");
    const resolvedFullName =
      requestedFullName ||
      matchedName ||
      googleIdentity.fullName ||
      normalizeProfileText(normalizedEmail.split("@")[0], 140) ||
      "Member";
    const resolvedDateOfBirth = requestedDateOfBirth || matchedDateOfBirth;

    const termsVersion = (await getLegalDocumentVersion("terms")) || 1;
    const cookieConsentVersion = (await getLegalDocumentVersion("privacy")) || termsVersion || 1;
    const termsAcceptedAt = didAcceptTerms ? new Date() : null;
    const cookieConsentAt = didAcceptCookies ? new Date() : null;
    const acceptedTermsVersion = didAcceptTerms ? termsVersion : null;
    const acceptedCookieConsentVersion = didAcceptCookies ? cookieConsentVersion : null;
    const generatedPassword = `${crypto.randomUUID()}${crypto.randomBytes(18).toString("hex")}`;
    const password_hash = await bcrypt.hash(generatedPassword, 10);

    let row = null;
    let claimedProfile = false;
    let claimColumnsSupported = false;

    if (matchedMember) {
      claimColumnsSupported = await supportsMemberProfileClaiming().catch(() => false);
    }

    if (churchMatch?.member) {
      if (isAdminRole(churchMatch.member.role)) {
        return res.status(409).json({ error: "This phone/email is linked to a staff account. Use admin login." });
      }
      if (!claimColumnsSupported) {
        return res.status(409).json({ error: "Phone or email already registered" });
      }
      if (!canClaimMemberProfile(churchMatch.member)) {
        return res.status(409).json({ error: "Account already claimed. Sign in instead." });
      }

      row = await claimExistingChurchMemberFromRegister({
        churchId: church.id,
        memberId: churchMatch.member.id,
        fullName: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        passwordHash: password_hash,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt,
        termsVersion: acceptedTermsVersion,
        cookieConsentAt,
        cookieConsentVersion: acceptedCookieConsentVersion,
      });
      claimedProfile = true;
    } else {
      const duplicate = await findAuthMember({ normalizedPhone, normalizedEmail });
      if (duplicate) {
        if (normalizedPhone && duplicate.phone === normalizedPhone) return res.status(409).json({ error: "Phone already registered" });
        if (normalizedEmail && duplicate.email && String(duplicate.email).toLowerCase() === normalizedEmail) {
          return res.status(409).json({ error: "Email already registered" });
        }
        return res.status(409).json({ error: "Phone or email already registered" });
      }

      row = await createAuthMember({
        full_name: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        password_hash,
        church_id: church?.id || null,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt,
        termsVersion: acceptedTermsVersion,
        cookieConsentAt,
        cookieConsentVersion: acceptedCookieConsentVersion,
      });
    }

    if (!row?.id) throw new Error("Failed to create user record");

    if (row.auth_source === "members") {
      try {
        if (row.church_id) {
          await upsertChurchMemberProfileFromRegister({
            churchId: row.church_id,
            memberId: row.id,
            actorMemberId: row.id,
            profileInput: registerProfileInput,
          });
          await promoteChurchMemberProfileTagAfterRegister({
            churchId: row.church_id,
            memberId: row.id,
          });
          // female or male, when they chose one at sign-up (founder 2026-11-23: "Sign-up: add it")
          if (normalizeMemberGender(req.body?.gender)) await saveMemberGender(db, row.church_id, row.id, req.body.gender);
        }
      } catch (err) {
        console.warn("[auth/google/member] profile upsert skipped", err?.message || err);
      }
      await markMemberEmailVerified(row.id);
      await touchMemberLastActive(row.id);
    }

    const created = row.auth_source === "members" ? await fetchMember(row.id) : row;
    const profile = toProfile(created);
    if (profile && !profile.churchName) profile.churchName = church?.name || null;
    const token = await signUserToken(created);
    return res.status(claimedProfile ? 200 : 201).json({
      ok: true,
      token,
      profile,
      member: profile,
      claimedProfile,
      oauthProvider: "google",
      existingAccount: false,
    });
  } catch (err) {
    if (isMemberCapacityLimitError(err)) return sendMemberCapacityError(res, err);
    if (err?.statusCode) {
      const payload = { error: err.message || "Google sign-in failed" };
      if (err?.code) payload.code = err.code;
      return res.status(err.statusCode).json(payload);
    }
    if (isUniqueViolation(err)) {
      return res.status(409).json({ error: "Phone or email already registered" });
    }
    console.error("[auth/google/member]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/apple/member", async (req, res) => {
  try {
    const mode = String(req.body?.mode || "login").trim().toLowerCase();
    if (!GOOGLE_MEMBER_AUTH_MODES.has(mode)) {
      return res.status(400).json({ error: "mode must be login, register, or continue" });
    }

    const appleIdentity = await verifyAppleIdentityToken(req.body?.identityToken);
    const normalizedEmail = appleIdentity.email;
    const rawPhoneInput = typeof req.body?.phone === "string" ? req.body.phone.trim() : "";
    const normalizedPhone = mode === "register" ? normalizePhone(req.body?.phone) : null;
    const identifierKey = normalizeLoginIdentifierKey(normalizedPhone, normalizedEmail || appleIdentity.appleUserId);

    if (mode === "login") {
      const lockState = await getAuthIdentifierAttemptState(identifierKey);
      if (lockState.locked) {
        res.setHeader("Retry-After", String(lockState.retryAfterSeconds));
        return res.status(429).json({
          error: "Too many login attempts for this account. Try again shortly.",
          code: "LOGIN_RATE_LIMITED",
          retryAfterSeconds: lockState.retryAfterSeconds,
        });
      }
    }

    if (mode === "register" && rawPhoneInput && !normalizedPhone) {
      return res.status(400).json({ error: "Enter a valid phone number" });
    }

    const appleLinkedMember = await findAuthMemberByAppleUserId(appleIdentity.appleUserId);
    const emailMatchedMember = !appleLinkedMember && normalizedEmail
      ? await findAuthMember({
          normalizedPhone: mode === "register" ? normalizedPhone : null,
          normalizedEmail,
        })
      : null;
    const existing = appleLinkedMember || emailMatchedMember;

    if (existing) {
      const existingEmail = normalizeEmail(existing.email);
      const existingPhone = normalizePhone(existing.phone);
      const existingAppleUserId = String(existing.apple_user_id || existing.appleUserId || "").trim();

      if (normalizedPhone && existingPhone === normalizedPhone && existingEmail && normalizedEmail && existingEmail !== normalizedEmail) {
        return res.status(409).json({ error: "Phone already registered" });
      }
      if (existingEmail && normalizedEmail && existingEmail !== normalizedEmail && !appleLinkedMember) {
        return res.status(409).json({ error: "Phone or email already registered" });
      }
      if (existingAppleUserId && existingAppleUserId !== appleIdentity.appleUserId) {
        return res.status(409).json({
          error: "This account is already linked to a different Apple account.",
          code: "APPLE_ACCOUNT_LINKED",
        });
      }
      if (isAdminRole(existing.role)) {
        return res.status(403).json({ error: "Use admin login" });
      }

      if (mode === "register") {
        return res.status(409).json({
          error: "Account already exists for this Apple email. Sign in instead.",
          code: "ACCOUNT_EXISTS",
          email: existingEmail || normalizedEmail || null,
        });
      }

      await clearAuthIdentifierFailures(identifierKey);

      if (existing.auth_source === "members" && existing.id) {
        await attachAppleUserIdToMember(existing.id, appleIdentity.appleUserId);
        if (normalizedEmail) await markMemberEmailVerified(existing.id);
        await touchMemberLastActive(existing.id);
      }

      const authRow =
        existing.auth_source === "members" && existing.id
          ? await fetchMember(existing.id).catch(() => existing)
          : existing;
      const profile = toProfile(authRow);
      const token = await signUserToken(authRow);
      return res.json({
        ok: true,
        token,
        profile,
        member: profile,
        oauthProvider: "apple",
        existingAccount: true,
      });
    }

    if (mode === "login") {
      await registerAuthIdentifierFailure(identifierKey);
      return res.status(404).json({
        error: "No account found for this Apple email. Create an account first.",
        code: "ACCOUNT_NOT_FOUND",
        email: normalizedEmail || null,
      });
    }

    const {
      fullName,
      joinCode,
      churchJoinCode,
      churchCode,
      dateOfBirth,
      birthDate,
      dob,
      acceptTerms,
      termsAccepted,
      acceptedTerms,
      acceptCookies,
      cookiesAccepted,
      acceptedCookies,
      cookieConsent,
    } = req.body || {};

    const requestedFullName =
      normalizeProfileText(fullName, 140) ||
      normalizeProfileText(normalizedEmail ? normalizedEmail.split("@")[0] : "", 140) ||
      "Apple Member";
    const requestedJoinCode = normalizeJoinCode(joinCode || churchJoinCode || churchCode);
    const requestedDateOfBirth = normalizeDateOfBirth(dateOfBirth || birthDate || dob);
    const didAcceptTerms = parseBool(acceptTerms ?? termsAccepted ?? acceptedTerms, false);
    const didAcceptCookies = parseBool(
      acceptCookies ?? cookiesAccepted ?? acceptedCookies ?? cookieConsent,
      false
    );
    const registerProfileInput = normalizeRegisterProfileInput(req.body || {});

    let church = null;
    let churchMatch = null;
    if (requestedJoinCode) {
      church = await db.oneOrNone(
        "select id, name, join_code from churches where upper(join_code)=upper($1) limit 1",
        [requestedJoinCode]
      );
      if (!church) return res.status(404).json({ error: "Invalid join code" });

      churchMatch = await findChurchMemberForRegister({
        churchId: church.id,
        normalizedPhone,
        normalizedEmail,
      });
      if (churchMatch?.conflict) {
        return res.status(409).json({ error: churchMatch.reason || "Phone or email already registered" });
      }
    }

    const matchedMember = churchMatch?.member || null;
    const matchedName = String(matchedMember?.full_name || "").trim();
    // a relative's record is never handed over: see signUpNameFitsRecord
    if (matchedMember && !isAdminRole(matchedMember.role) && canClaimMemberProfile(matchedMember) && !signUpNameFitsRecord(requestedFullName, matchedName)) {
      return res.status(409).json({ error: SIGN_UP_SOMEONE_ELSES_RECORD(church.name), code: "SOMEONE_ELSES_RECORD" });
    }
    const matchedDateOfBirth = normalizeDateOfBirth(matchedMember?.date_of_birth || "");
    const resolvedFullName = requestedFullName || matchedName || "Member";
    const resolvedDateOfBirth = requestedDateOfBirth || matchedDateOfBirth;

    const termsVersion = (await getLegalDocumentVersion("terms")) || 1;
    const cookieConsentVersion = (await getLegalDocumentVersion("privacy")) || termsVersion || 1;
    const termsAcceptedAt = didAcceptTerms ? new Date() : null;
    const cookieConsentAt = didAcceptCookies ? new Date() : null;
    const acceptedTermsVersion = didAcceptTerms ? termsVersion : null;
    const acceptedCookieConsentVersion = didAcceptCookies ? cookieConsentVersion : null;
    const generatedPassword = `${crypto.randomUUID()}${crypto.randomBytes(18).toString("hex")}`;
    const password_hash = await bcrypt.hash(generatedPassword, 10);

    let row = null;
    let claimedProfile = false;
    let claimColumnsSupported = false;

    if (matchedMember) {
      claimColumnsSupported = await supportsMemberProfileClaiming().catch(() => false);
    }

    if (churchMatch?.member) {
      if (isAdminRole(churchMatch.member.role)) {
        return res.status(409).json({ error: "This phone/email is linked to a staff account. Use admin login." });
      }
      if (!claimColumnsSupported) {
        return res.status(409).json({ error: "Phone or email already registered" });
      }
      if (!canClaimMemberProfile(churchMatch.member)) {
        return res.status(409).json({ error: "Account already claimed. Sign in instead." });
      }

      row = await claimExistingChurchMemberFromRegister({
        churchId: church.id,
        memberId: churchMatch.member.id,
        fullName: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        passwordHash: password_hash,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt,
        termsVersion: acceptedTermsVersion,
        cookieConsentAt,
        cookieConsentVersion: acceptedCookieConsentVersion,
        appleUserId: appleIdentity.appleUserId,
        profileClaimSource: "APPLE",
      });
      claimedProfile = true;
    } else {
      const duplicate = await findAuthMember({ normalizedPhone, normalizedEmail });
      if (duplicate) {
        if (normalizedPhone && duplicate.phone === normalizedPhone) return res.status(409).json({ error: "Phone already registered" });
        if (normalizedEmail && duplicate.email && String(duplicate.email).toLowerCase() === normalizedEmail) {
          return res.status(409).json({ error: "Email already registered" });
        }
        return res.status(409).json({ error: "Phone or email already registered" });
      }

      row = await createAuthMember({
        full_name: resolvedFullName,
        normalizedPhone,
        normalizedEmail,
        password_hash,
        church_id: church?.id || null,
        normalizedDateOfBirth: resolvedDateOfBirth,
        termsAcceptedAt,
        termsVersion: acceptedTermsVersion,
        cookieConsentAt,
        cookieConsentVersion: acceptedCookieConsentVersion,
        appleUserId: appleIdentity.appleUserId,
        profileClaimSource: "APPLE",
      });
    }

    if (!row?.id) throw new Error("Failed to create user record");

    if (row.auth_source === "members") {
      await attachAppleUserIdToMember(row.id, appleIdentity.appleUserId);
      try {
        if (row.church_id) {
          await upsertChurchMemberProfileFromRegister({
            churchId: row.church_id,
            memberId: row.id,
            actorMemberId: row.id,
            profileInput: registerProfileInput,
          });
          await promoteChurchMemberProfileTagAfterRegister({
            churchId: row.church_id,
            memberId: row.id,
          });
          // female or male, when they chose one at sign-up (founder 2026-11-23: "Sign-up: add it")
          if (normalizeMemberGender(req.body?.gender)) await saveMemberGender(db, row.church_id, row.id, req.body.gender);
        }
      } catch (err) {
        console.warn("[auth/apple/member] profile upsert skipped", err?.message || err);
      }
      if (normalizedEmail) await markMemberEmailVerified(row.id);
      await touchMemberLastActive(row.id);
    }

    const created = row.auth_source === "members" ? await fetchMember(row.id) : row;
    const profile = toProfile(created);
    if (profile && !profile.churchName) profile.churchName = church?.name || null;
    const token = await signUserToken(created);
    return res.status(claimedProfile ? 200 : 201).json({
      ok: true,
      token,
      profile,
      member: profile,
      claimedProfile,
      oauthProvider: "apple",
      existingAccount: false,
    });
  } catch (err) {
    if (isMemberCapacityLimitError(err)) return sendMemberCapacityError(res, err);
    if (err?.statusCode) {
      const payload = { error: err.message || "Apple sign-in failed" };
      if (err?.code) payload.code = err.code;
      return res.status(err.statusCode).json(payload);
    }
    if (isUniqueViolation(err)) {
      return res.status(409).json({ error: "Phone or email already registered" });
    }
    console.error("[auth/apple/member]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login", async (req, res) => {
  try {
    return await handleLogin(req, res, null);
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[auth/login]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/member", async (req, res) => {
  try {
    return await handleLogin(req, res, "member");
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    console.error("[auth/login/member]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/admin", async (req, res) => {
  try {
    return await handleLogin(req, res, "admin");
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[auth/login/admin]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/admin/verify-2fa", async (req, res) => {
  try {
    const verification = await verifyLoginTwoFactorChallenge({
      challengeId: req.body?.challengeId,
      role: "admin",
      code: req.body?.code,
      token: req.body?.token,
    });
    if (!verification.ok) {
      return res.status(verification.status || 400).json({ error: verification.error, code: verification.code });
    }

    const memberId = verification.challenge?.memberId;
    if (!memberId) {
      return res.status(400).json({ error: "Invalid two-factor challenge.", code: "TWO_FACTOR_INVALID" });
    }

    const member = await fetchMember(memberId).catch(() => null);

    if (!member || !isAdminRole(member.role)) {
      return res.status(403).json({ error: "Admin login required" });
    }

    await touchMemberLastActive(member.id);

    const profile = toProfile(member);
    const token = await signUserToken(member);
    return res.json({ ok: true, token, profile, member: profile });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/login/admin/verify-2fa]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/admin/resend-2fa", async (req, res) => {
  try {
    const result = await resendLoginTwoFactorChallenge({
      challengeId: req.body?.challengeId,
      role: "admin",
    });
    if (!result.ok) {
      return res.status(result.status || 400).json({ error: result.error, code: result.code });
    }
    return res.json(twoFactorResponsePayload(result.challenge));
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[auth/login/admin/resend-2fa]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/super", async (req, res) => {
  try {
    const result = await authenticateSuperAdmin(req.body?.identifier || req.body?.email, req.body?.password);
    if (!result.ok) {
      return res.status(result.status).json({ error: result.error });
    }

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
    });
    return res.json(twoFactorResponsePayload(challenge));
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/login/super]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/super/resend-2fa", async (req, res) => {
  try {
    const result = await resendLoginTwoFactorChallenge({
      challengeId: req.body?.challengeId,
      role: "super",
    });
    if (!result.ok) {
      return res.status(result.status || 400).json({ error: result.error, code: result.code });
    }
    return res.json(twoFactorResponsePayload(result.challenge));
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    if (isTwoFactorDeliveryFailure(err)) {
      return res.status(503).json(twoFactorDeliveryErrorPayload(err));
    }
    console.error("[auth/login/super/resend-2fa]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/login/super/verify-2fa", async (req, res) => {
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

    const email = normalizeEmail(verification.challenge?.email);
    const config = await getResolvedSuperAdminConfig();
    if (!email || !config?.email || email !== config.email) {
      return res.status(401).json({ error: "Invalid credentials" });
    }

    return res.json({
      ok: true,
      token: signSuperToken(email),
      profile: { role: "super", email, fullName: "Super Admin" },
    });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("two-factor sign-in upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/login/super/verify-2fa]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

// Five wrong codes spend a password-reset or email-verification code; a new one must be requested. The sign-in limiter
// counts per address, so guessing from many addresses was never stopped (security review 2026-09-30).
const MAX_WRONG_CODES = 5;
const WRONG_CODES_MESSAGE = "Too many wrong codes. Request a new code.";
const CODE_COLUMNS = { reset: "password_reset", verify: "email_verification" };
async function wrongCodesSpent(kind, memberId) {
  const c = CODE_COLUMNS[kind];
  const row = await db.oneOrNone(`select coalesce(${c}_attempts, 0) as n from members where id = $1`, [memberId]);
  return Number(row?.n || 0) >= MAX_WRONG_CODES;
}
async function countWrongCode(kind, memberId) {
  const c = CODE_COLUMNS[kind];
  const row = await db.oneOrNone(
    `update members set
       ${c}_attempts = coalesce(${c}_attempts, 0) + 1,
       ${c}_code_hash = case when coalesce(${c}_attempts, 0) + 1 >= $2 then null else ${c}_code_hash end,
       ${c}_token_hash = case when coalesce(${c}_attempts, 0) + 1 >= $2 then null else ${c}_token_hash end
     where id = $1 returning ${c}_attempts as n`,
    [memberId, MAX_WRONG_CODES]
  );
  return Number(row?.n || 0) >= MAX_WRONG_CODES;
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

router.post("/verify-email", async (req, res) => {
  try {
    if (!(await supportsMemberEmailVerification())) {
      return res.status(503).json({ error: "Email verification upgrade in progress. Please retry shortly." });
    }

    const identifier = typeof req.body?.identifier === "string" ? req.body.identifier : req.body?.email;
    const email = typeof req.body?.email === "string" ? req.body.email : "";
    const code = typeof req.body?.code === "string" ? req.body.code.trim() : "";
    const token = typeof req.body?.token === "string" ? req.body.token.trim() : "";

    if (!identifier && !email) {
      return res.status(400).json({ error: "identifier or email is required" });
    }
    if (!code && !token) {
      return res.status(400).json({ error: "code or token is required" });
    }

    const member = await resolveMemberForVerification(identifier, email);
    if (!member) return res.status(404).json({ error: "Account not found" });
    if (member.email_verified) {
      return res.json({ ok: true, alreadyVerified: true, signInRequired: true, message: "Your email is already verified. Sign in to continue." });
    }

    if (verificationExpired(member.email_verification_expires_at)) {
      return res.status(400).json({ error: "Verification code has expired. Request a new code." });
    }
    if (await wrongCodesSpent("verify", member.id)) return res.status(400).json({ error: WRONG_CODES_MESSAGE });

    const codeOk = code ? verificationCodeMatches(code, member.email_verification_code_hash) : false;
    const tokenOk = token ? verificationTokenMatches(token, member.email_verification_token_hash) : false;
    if (!codeOk && !tokenOk) {
      const spent = await countWrongCode("verify", member.id);
      return res.status(400).json({ error: spent ? WRONG_CODES_MESSAGE : "Invalid verification code or link." });
    }

    const updated = await consumeMemberEmailVerification(member, codeOk, tokenOk);
    if (!updated) return res.status(409).json({ error: "This verification was used, replaced or expired. Sign in or request a new code." });

    const profile = toProfile(updated);
    const signed = await signUserToken(updated, { expectedSessionVersion: updated.session_version });
    return res.json({ ok: true, token: signed, profile, member: profile });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (String(err?.message || "").toLowerCase().includes("verification upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/verify-email]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.get("/verify-email", async (req, res) => {
  try {
    if (!(await supportsMemberEmailVerification())) {
      if (req.accepts("html")) {
        return res.status(503).send(
          renderVerificationResultHtml({
            title: "Verification unavailable",
            message: "Email verification is temporarily unavailable. Please try again shortly.",
            ok: false,
          })
        );
      }
      return res.status(503).json({ error: "Email verification upgrade in progress. Please retry shortly." });
    }

    const identifier = typeof req.query?.identifier === "string" ? req.query.identifier : req.query?.email;
    const email = typeof req.query?.email === "string" ? req.query.email : "";
    const code = typeof req.query?.code === "string" ? req.query.code.trim() : "";
    const token = typeof req.query?.token === "string" ? req.query.token.trim() : "";

    if (!identifier && !email) {
      const msg = "identifier or email is required";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message: msg, ok: false }));
      }
      return res.status(400).json({ error: msg });
    }
    if (!code && !token) {
      const msg = "code or token is required";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message: msg, ok: false }));
      }
      return res.status(400).json({ error: msg });
    }

    const member = await resolveMemberForVerification(identifier, email);
    if (!member) {
      const msg = "Account not found";
      if (req.accepts("html")) {
        return res.status(404).send(renderVerificationResultHtml({ title: "Verification failed", message: msg, ok: false }));
      }
      return res.status(404).json({ error: msg });
    }

    if (member.email_verified) {
      const message = "Your email is already verified. You can return to the app and sign in.";
      if (req.accepts("html")) {
        return res.status(200).send(renderVerificationResultHtml({ title: "Already verified", message, ok: true }));
      }
      return res.json({ ok: true, alreadyVerified: true, signInRequired: true, message });
    }

    if (verificationExpired(member.email_verification_expires_at)) {
      const message = "Verification code has expired. Request a new code.";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification expired", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }

    const spentBefore = await wrongCodesSpent("verify", member.id);
    const codeOk = !spentBefore && code ? verificationCodeMatches(code, member.email_verification_code_hash) : false;
    const tokenOk = !spentBefore && token ? verificationTokenMatches(token, member.email_verification_token_hash) : false;
    if (!codeOk && !tokenOk) {
      const spent = spentBefore || (await countWrongCode("verify", member.id));
      const message = spent ? WRONG_CODES_MESSAGE : "Invalid verification code or link.";
      if (req.accepts("html")) {
        return res.status(400).send(renderVerificationResultHtml({ title: "Verification failed", message, ok: false }));
      }
      return res.status(400).json({ error: message });
    }

    const updated = await consumeMemberEmailVerification(member, codeOk, tokenOk);
    if (!updated) {
      const message = "This verification was used, replaced or expired. Sign in or request a new code.";
      if (req.accepts("html")) return res.status(409).send(renderVerificationResultHtml({ title: "Verification unavailable", message, ok: false }));
      return res.status(409).json({ error: message });
    }

    const successMessage = "Email verified successfully. You can now continue in Churpay.";
    if (req.accepts("html")) {
      return res.status(200).send(renderVerificationResultHtml({ title: "Email verified", message: successMessage, ok: true }));
    }

    const profile = toProfile(updated);
    const signed = await signUserToken(updated, { expectedSessionVersion: updated.session_version });
    return res.json({ ok: true, token: signed, profile, member: profile });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (String(err?.message || "").toLowerCase().includes("verification upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/verify-email-get]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/resend-verification", async (req, res) => {
  try {
    if (!(await supportsMemberEmailVerification())) {
      return res.status(503).json({ error: "Email verification upgrade in progress. Please retry shortly." });
    }

    const identifier = typeof req.body?.identifier === "string" ? req.body.identifier : req.body?.email;
    const email = typeof req.body?.email === "string" ? req.body.email : "";
    if (!identifier && !email) {
      return res.status(400).json({ error: "identifier or email is required" });
    }

    const member = await resolveMemberForVerification(identifier, email);
    if (!member) return res.status(404).json({ error: "Account not found" });
    if (member.email_verified) {
      return res.json({
        ok: true,
        alreadyVerified: true,
        email: member.email,
      });
    }

    const verification = await issueMemberEmailVerification(member);
    return res.json({
      ok: true,
      verificationRequired: true,
      email: member.email,
      expiresAt: verification.expiresAt,
      provider: verification.delivery?.provider || "log",
    });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("verification upgrade")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/resend-verification]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/password-reset/request", async (req, res) => {
  try {
    const identifier = typeof req.body?.identifier === "string" ? req.body.identifier : req.body?.email;
    const normalizedPhone = normalizePhone(identifier);
    const normalizedEmail = normalizeEmail(identifier);
    if (!normalizedPhone && !normalizedEmail) {
      return res.status(400).json({ error: "Phone or email is required" });
    }

    // Always return ok to avoid account enumeration.
    const member = await findAuthMember({ normalizedPhone, normalizedEmail });
    if (member?.auth_source === "members" && normalizeEmail(member?.email)) {
      try {
        await issueMemberPasswordReset(member);
      } catch (err) {
        if (String(err?.message || "").toLowerCase().includes("upgrade in progress")) {
          return res.status(503).json({ error: err.message });
        }
        console.error("[auth/password-reset/request] issue error", err?.message || err, err?.stack);
      }
    }

    return res.json({ ok: true });
  } catch (err) {
    if (String(err?.message || "").toLowerCase().includes("upgrade in progress")) {
      return res.status(503).json({ error: err.message });
    }
    console.error("[auth/password-reset/request] error", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.post("/password-reset/confirm", async (req, res) => {
  try {
    if (!(await supportsMemberPasswordReset())) {
      return res.status(503).json({ error: "Password reset upgrade in progress. Please retry shortly." });
    }

    const identifier = typeof req.body?.identifier === "string" ? req.body.identifier : req.body?.email;
    const normalizedPhone = normalizePhone(identifier);
    const normalizedEmail = normalizeEmail(identifier);
    const code = typeof req.body?.code === "string" ? req.body.code.trim() : "";
    const token = typeof req.body?.token === "string" ? req.body.token.trim() : "";
    const newPassword = typeof req.body?.newPassword === "string" ? req.body.newPassword : "";
    const newPasswordConfirm =
      typeof req.body?.newPasswordConfirm === "string"
        ? req.body.newPasswordConfirm
        : typeof req.body?.confirmPassword === "string"
          ? req.body.confirmPassword
          : "";

    if (!normalizedPhone && !normalizedEmail) {
      return res.status(400).json({ error: "Phone or email is required" });
    }
    if (!code && !token) {
      return res.status(400).json({ error: "Verification code is required" });
    }
    if (!newPassword || newPassword.length < 6) {
      return res.status(400).json({ error: "Password must be at least 6 characters" });
    }
    if (newPassword !== newPasswordConfirm) {
      return res.status(400).json({ error: "Passwords do not match" });
    }

    const member = await db.oneOrNone(
      `
      select
        id,
        phone,
        email,
        username,
        password_reset_token_hash,
        password_reset_code_hash,
        password_reset_expires_at,
        password_reset_used_at
      from members
      where (coalesce($1::text,'') <> '' and phone::text = $1::text)
         or (coalesce($2::text,'') <> '' and lower(email::text) = lower($2::text))
      limit 1
      `,
      [normalizedPhone, normalizedEmail]
    );

    if (!member) {
      return res.status(400).json({ error: "Invalid verification code or expired." });
    }

    if (member.password_reset_used_at) {
      return res.status(400).json({ error: "This reset code has already been used. Request a new code." });
    }

    if (verificationExpired(member.password_reset_expires_at)) {
      return res.status(400).json({ error: "Reset code has expired. Request a new code." });
    }
    if (await wrongCodesSpent("reset", member.id)) return res.status(400).json({ error: WRONG_CODES_MESSAGE });

    const codeOk = code ? verificationCodeMatches(code, member.password_reset_code_hash) : false;
    const tokenOk = token ? verificationTokenMatches(token, member.password_reset_token_hash) : false;
    if (!codeOk && !tokenOk) {
      const spent = await countWrongCode("reset", member.id);
      return res.status(400).json({ error: spent ? WRONG_CODES_MESSAGE : "Invalid verification code or expired." });
    }

    const hash = await bcrypt.hash(newPassword, 10);
    await db.none(
      `
      update members
      set
        password_hash = $2,
        password_reset_token_hash = null,
        password_reset_code_hash = null,
        password_reset_expires_at = null,
        password_reset_sent_at = now(),
        password_reset_used_at = now(),
        updated_at = now()
      where id = $1
      `,
      [member.id, hash]
    );
    // A new password ends the "too many sign-in attempts" lock on every way this person signs in (founder
    // 2026-09-30: locked out after trying the old password, then reset it and still had to wait 15 minutes).
    for (const key of [
      normalizeLoginIdentifierKey(normalizePhone(member.phone), null),
      normalizeLoginIdentifierKey(null, normalizeEmail(member.email)),
      normalizeLoginIdentifierKey(null, null, String(member.username || "").trim().toLowerCase() || null),
    ]) {
      if (key) await clearAuthIdentifierFailures(key).catch(() => {});
    }

    return res.json({ ok: true });
  } catch (err) {
    console.error("[auth/password-reset/confirm] error", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

async function handleGetMe(req, res) {
  try {
    await touchMemberLastActive(req.user.id);
    const row = await fetchMember(req.user.id);
    const profile = toProfile(row);
    // a church login says whose hands it is in, so the portal greets that person (2026-10-14)
    const office = await db
      .oneOrNone("select u.full_name as name from members m left join members u on u.id = m.used_by_member_pk where m.id = $1 and m.account_type = 'OFFICE'", [req.user.id])
      .catch(() => null);
    if (office && profile) Object.assign(profile, { churchLogin: true, usedByName: office.name || null });
    // male or female, as the person said it (the app's profile shows and changes it)
    if (profile) profile.gender = await readMemberGender(db, row?.church_id, req.user.id).catch(() => null);
    return res.json({ profile, member: profile });
  } catch (err) {
    console.error("[profile/me]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
}

async function deleteCurrentMemberAccount(memberId) {
  const id = String(memberId || "").trim();
  if (!id) {
    throw Object.assign(new Error("Missing member id"), { statusCode: 400 });
  }

  const columns = await getMembersTableColumns();
  const anonymizedPasswordHash = await bcrypt.hash(`${crypto.randomUUID()}${crypto.randomBytes(18).toString("hex")}`, 10);
  const deletedAt = new Date();

  await db.tx(async (t) => {
    const safeNone = async (sql, params = []) => {
      try {
        await t.none(sql, params);
      } catch (err) {
        if (!isRecoverableSqlError(err)) throw err;
      }
    };

    await safeNone("delete from push_tokens where member_id=$1", [id]);
    await safeNone("delete from notifications where member_id=$1", [id]);
    await safeNone("delete from notification_outbox where member_id=$1", [id]);
    await safeNone("delete from member_payment_methods where member_id=$1", [id]);
    await safeNone("delete from auth_login_challenges where member_id=$1", [id]);
    await safeNone("delete from church_member_profiles where member_pk=$1", [id]);
    await safeNone("delete from church_family_relationships where member_pk=$1 or related_member_pk=$1", [id]);
    await safeNone("delete from church_group_members where member_pk=$1", [id]);

    await safeNone(
      `
      update recurring_givings
      set
        status='CANCELLED',
        cancelled_at=coalesce(cancelled_at, now()),
        payfast_token=null,
        paystack_authorization_code=null,
        paystack_authorization_email=null,
        paystack_authorization_signature=null,
        last_error='Cancelled because member deleted their account',
        updated_at=now()
      where member_id=$1
        and status not in ('CANCELLED','COMPLETED')
      `,
      [id]
    );
    await safeNone(
      `
      update recurring_givings
      set status='CANCELLED', cancelled_at=coalesce(cancelled_at, now()), updated_at=now()
      where member_id=$1
        and status not in ('CANCELLED','COMPLETED')
      `,
      [id]
    );

    const updates = [
      "full_name = $1",
      "phone = null",
      "email = null",
      "password_hash = $2",
      "role = 'member'",
      "church_id = null",
    ];
    const params = ["Deleted ChurPay account", anonymizedPasswordHash];
    let idx = params.length + 1;

    const nullMemberColumns = [
      "organization_id", // else the sync trigger copies it back into church_id and the account stays in the church
      "date_of_birth",
      "apple_user_id",
      "account_type",
      "device_mode",
      "username",
      "payfast_adhoc_token",
      "payfast_adhoc_token_revoked_at",
      "paystack_authorization_code",
      "paystack_authorization_email",
      "paystack_authorization_signature",
      "paystack_card_type",
      "paystack_card_brand",
      "paystack_card_last4",
      "paystack_card_exp_month",
      "paystack_card_exp_year",
      "paystack_authorization_created_at",
      "last_active_at",
      "email_verification_token_hash",
      "email_verification_code_hash",
      "email_verification_expires_at",
      "email_verification_sent_at",
      "password_reset_token_hash",
      "password_reset_code_hash",
      "password_reset_expires_at",
      "password_reset_sent_at",
      "password_reset_used_at",
    ];
    for (const column of nullMemberColumns) {
      if (columns.has(column)) updates.push(`${column} = null`);
    }

    if (columns.has("paystack_authorization_revoked_at")) updates.push("paystack_authorization_revoked_at = now()");
    if (columns.has("email_verified")) updates.push("email_verified = false");
    if (columns.has("email_verified_at")) updates.push("email_verified_at = null");
    if (columns.has("profile_claimed_at")) updates.push("profile_claimed_at = null");
    if (columns.has("profile_claim_source")) updates.push("profile_claim_source = 'ACCOUNT_DELETED'");
    if (columns.has("deleted_at")) {
      updates.push(`deleted_at = $${idx++}`);
      params.push(deletedAt);
    }
    if (columns.has("updated_at")) updates.push("updated_at = now()");

    params.push(id);
    const memberIdParam = idx;
    const result = await t.result(
      `update members set ${updates.join(", ")} where id = $${memberIdParam}`,
      params
    );
    if (!result.rowCount) {
      throw Object.assign(new Error("Account not found"), { statusCode: 404 });
    }
  });

  return {
    ok: true,
    deletedAt: deletedAt.toISOString(),
    retainedRecords:
      "Donation, receipt, reconciliation, audit, dispute, and legally required finance records may be retained.",
  };
}

router.get("/me", requireAuth, handleGetMe);
router.get("/profile/me", requireAuth, handleGetMe);

router.delete("/me", requireAuth, async (req, res) => {
  try {
    const result = await deleteCurrentMemberAccount(req.user.id);
    return res.json(result);
  } catch (err) {
    if (err?.statusCode) return res.status(err.statusCode).json({ error: err.message });
    console.error("[profile/delete]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.delete("/profile/me", requireAuth, async (req, res) => {
  try {
    const result = await deleteCurrentMemberAccount(req.user.id);
    return res.json(result);
  } catch (err) {
    if (err?.statusCode) return res.status(err.statusCode).json({ error: err.message });
    console.error("[profile/delete]", err?.message || err, err?.stack);
    return res.status(500).json(internalErrorPayload(err));
  }
});

router.patch("/profile/me", requireAuth, async (req, res) => {
  try {
    const { fullName, phone, email, password, currentPassword } = req.body || {};
    const hasDobInput =
      Object.prototype.hasOwnProperty.call(req.body || {}, "dateOfBirth") ||
      Object.prototype.hasOwnProperty.call(req.body || {}, "birthDate") ||
      Object.prototype.hasOwnProperty.call(req.body || {}, "dob");
    const rawDobInput = hasDobInput
      ? req.body?.dateOfBirth ?? req.body?.birthDate ?? req.body?.dob
      : undefined;
    const acceptTermsInput = parseBool(
      req.body?.acceptTerms ?? req.body?.termsAccepted ?? req.body?.acceptedTerms,
      null
    );
    const acceptCookiesInput = parseBool(
      req.body?.acceptCookies ?? req.body?.cookiesAccepted ?? req.body?.acceptedCookies ?? req.body?.cookieConsent,
      null
    );
    const profileDetailsInput = normalizeRegisterProfileInput(req.body || {});
    if (
      profileDetailsInput.hasProfilePhotoInput &&
      profileDetailsInput.profilePhotoDataUrl === null &&
      String(
        req.body?.profilePhotoDataUrl ?? req.body?.profilePhoto ?? req.body?.avatarDataUrl ?? req.body?.photoDataUrl ?? ""
      ).trim() !== ""
    ) {
      return res.status(400).json({ error: "Profile photo must be a JPEG, PNG, or WebP image under 1MB." });
    }
    const hasConsentContactInput = Object.prototype.hasOwnProperty.call(req.body || {}, "consentContact");
    const hasConsentDataInput = Object.prototype.hasOwnProperty.call(req.body || {}, "consentData");
    if (hasConsentContactInput && profileDetailsInput.consentContact === null) {
      return res.status(400).json({ error: "consentContact must be true or false." });
    }
    if (hasConsentDataInput && profileDetailsInput.consentData === null) {
      return res.status(400).json({ error: "consentData must be true or false." });
    }
    const hasProfileDetailsInput = Object.values(profileDetailsInput).some((value) => {
      if (value === null || typeof value === "undefined") return false;
      if (typeof value === "boolean") return value;
      return String(value).trim().length > 0;
    });
    const profileDetailsTouched = hasProfileDetailsInput || profileDetailsInput.hasProfilePhotoInput;
    let normalizedDobInput = null;
    if (hasDobInput && rawDobInput !== null && String(rawDobInput || "").trim() !== "") {
      normalizedDobInput = normalizeDateOfBirth(rawDobInput);
      if (!normalizedDobInput) {
        return res.status(400).json({ error: "Date of birth must be YYYY-MM-DD (or DD-MM-YYYY)." });
      }
    }
    const updates = [];
    const params = [];
    let idx = 1;
    const membersColumns = await getMembersTableColumns();

    if (typeof fullName === "string" && fullName.trim().length > 120) {
      return res.status(400).json({ error: "That name is too long. Use 120 characters or fewer." });
    }
    if (typeof fullName === "string" && fullName.trim()) {
      updates.push(`full_name = $${idx++}`);
      params.push(fullName.trim());
    }

    if (typeof phone !== "undefined") {
      const normalized = normalizePhone(phone);
      if (normalized) {
        const existing = await db.oneOrNone("select id from members where phone=$1 and id<>$2", [normalized, req.user.id]);
        if (existing) return res.status(409).json({ error: "Phone already registered" });
        updates.push(`phone = $${idx++}`);
        params.push(normalized);
      } else {
        updates.push("phone = null");
      }
    }

    if (typeof email !== "undefined") {
      const normalized = normalizeEmail(email);
      if (normalized) {
        const existing = await db.oneOrNone("select id from members where lower(email)=lower($1) and id<>$2", [normalized, req.user.id]);
        if (existing) return res.status(409).json({ error: "Email already registered" });
        updates.push(`email = $${idx++}`);
        params.push(normalized);
      } else {
        return res.status(400).json({ error: "Email is required" });
      }
    }

    if (typeof password === "string" && password.trim()) {
      if (password.trim().length < 6) return res.status(400).json({ error: "Password must be at least 6 characters" });
      const existingAuth = await db.oneOrNone("select password_hash from members where id=$1 limit 1", [req.user.id]);
      const existingHash = String(existingAuth?.password_hash || "").trim();
      if (existingHash) {
        const currentPlain = String(currentPassword || "").trim();
        if (!currentPlain) return res.status(400).json({ error: "Current password is required to change password." });
        const currentMatches = await bcrypt.compare(currentPlain, existingHash).catch(() => false);
        // 422, not 401: a 401 makes the apps sign the person out
        if (!currentMatches) return res.status(422).json({ error: "Current password is incorrect.", code: "CURRENT_PASSWORD_INCORRECT" });
      }
      const hash = await bcrypt.hash(password.trim(), 10);
      updates.push(`password_hash = $${idx++}`);
      params.push(hash);
    }

    if (hasDobInput && membersColumns.has("date_of_birth")) {
      if (normalizedDobInput) {
        updates.push(`date_of_birth = $${idx++}`);
        params.push(normalizedDobInput);
      } else {
        updates.push("date_of_birth = null");
      }
    }

    if (acceptTermsInput === true && membersColumns.has("terms_accepted_at")) {
      updates.push(`terms_accepted_at = $${idx++}`);
      params.push(new Date());
      if (membersColumns.has("terms_version")) {
        updates.push(`terms_version = $${idx++}`);
        params.push((await getLegalDocumentVersion("terms")) || 1);
      }
    }

    if (acceptCookiesInput === true && membersColumns.has("cookie_consent_at")) {
      updates.push(`cookie_consent_at = $${idx++}`);
      params.push(new Date());
      if (membersColumns.has("cookie_consent_version")) {
        updates.push(`cookie_consent_version = $${idx++}`);
        params.push((await getLegalDocumentVersion("privacy")) || 1);
      }
    }

    // a change that is only the gender is a change too
    const genderTouched = Object.prototype.hasOwnProperty.call(req.body || {}, "gender");
    if (!updates.length && !profileDetailsTouched && !genderTouched) return res.status(400).json({ error: "No updates supplied" });

    if (updates.length) {
      if (membersColumns.has("updated_at")) updates.push("updated_at = now()");
      params.push(req.user.id);
      await db.none(`update members set ${updates.join(", ")} where id = $${idx}`, params);
    }

    const baseMember = await fetchMember(req.user.id);
    if (profileDetailsTouched && baseMember?.church_id) {
      await upsertChurchMemberProfileFromRegister({
        churchId: baseMember.church_id,
        memberId: req.user.id,
        actorMemberId: req.user.id,
        profileInput: req.body || {},
      });
      await promoteChurchMemberProfileTagAfterRegister({
        churchId: baseMember.church_id,
        memberId: req.user.id,
      });
    }

    const fresh = await fetchMember(req.user.id);
    const profile = toProfile(fresh);
    // male or female, when the app sends it ("" clears it); kept on their profile in their church
    if (profile && fresh?.church_id) {
      profile.gender = Object.prototype.hasOwnProperty.call(req.body || {}, "gender")
        ? await saveMemberGender(db, fresh.church_id, req.user.id, req.body.gender)
        : await readMemberGender(db, fresh.church_id, req.user.id).catch(() => null);
    }
    res.json({ profile, member: profile });
  } catch (err) {
    console.error("[profile/update]", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/profile/church", requireAuth, async (req, res) => {
  try {
    const joinCode = typeof req.body?.joinCode === "string" ? req.body.joinCode.trim() : "";
    if (!joinCode) return res.status(400).json({ error: "Join code is required" });

    const church = await db.oneOrNone("select id, name, join_code from churches where upper(join_code)=upper($1)", [joinCode]);
    if (!church) return res.status(404).json({ error: "Invalid join code" });

    const currentMember = await fetchMember(req.user.id);
    if (String(currentMember?.church_id || "") !== String(church.id || "")) {
      await assertChurchCanAddMember(db, church.id);
    }
    await db.none("update members set church_id=$1, updated_at=now() where id=$2", [church.id, req.user.id]);

    const fresh = await fetchMember(req.user.id);
    const profile = toProfile(fresh);
    // Church is encoded into the JWT payload (church_id), so re-issue a token after switching
    // to avoid the client having to log out/in for the new church to take effect.
    const token = await signUserToken(fresh);
    const scope = toOrganizationPayload(church);
    res.json({ ok: true, token, profile, member: profile, ...scope });
  } catch (err) {
    if (err?.code === "ACCOUNT_CLOSED") return res.status(403).json({ error: err.message, code: err.code }); // marked as deceased by their church
    if (isMemberCapacityLimitError(err)) return sendMemberCapacityError(res, err);
    console.error("[profile/church]", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/churches/join", async (req, res) => {
  try {
    const joinCode = typeof req.body?.joinCode === "string" ? req.body.joinCode.trim() : "";
    if (!joinCode) return res.status(400).json({ error: "Join code is required" });

    const church = await db.oneOrNone("select id, name, join_code from churches where upper(join_code)=upper($1)", [joinCode]);
    if (!church) return res.status(404).json({ error: "Invalid join code" });

    return res.json(toOrganizationPayload(church));
  } catch (err) {
    console.error("[churches/join]", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/church/me", requireAuth, async (req, res) => {
  try {
    const member = await fetchMember(req.user.id);
    if (!member?.church_id) {
      return res.status(404).json({ error: "No church assigned" });
    }

    const church = await fetchChurch(member.church_id);
    if (!church) {
      return res.status(404).json({ error: "Church not found" });
    }

    // isDemo lets tooling (the smoke scripts' guard) tell the shared demo church from a real one
    const payload = toOrganizationPayload(church);
    // look: the church's cover photo, welcome line and links for member Home (founder 2026-10-27)
    const look = await loadChurchLook(db, member.church_id).catch(() => null);
    const organization = { ...payload.church, isDemo: await isDemoChurch(member.church_id), look };
    return res.json({ ...payload, church: organization, organization });
  } catch (err) {
    console.error("[church/me]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/church/me", requireAdmin, async (req, res) => {
  try {
    const name = typeof req.body?.name === "string" ? req.body.name.trim() : "";
    const requestedJoinCode = normalizeJoinCode(req.body?.joinCode);
    const logoUrl = typeof req.body?.logoUrl === "string" ? req.body.logoUrl.trim() : "";
    if (!name) return res.status(400).json({ error: "Church name is required" });
    if (!logoUrl) return res.status(400).json({ error: "Church logo is required" });
    let serviceSchedule = [];
    try {
      serviceSchedule = normalizeChurchServiceSchedule(req.body?.serviceSchedule, { requireOne: true });
    } catch (err) {
      return res.status(400).json({ error: err?.message || "Add at least one weekly service time." });
    }

    const member = await fetchMember(req.user.id);
    if (member?.church_id) {
      return res.status(409).json({ error: "Admin already linked to a church" });
    }

    if (requestedJoinCode) {
      const existingCode = await db.oneOrNone("select id from churches where upper(join_code)=upper($1)", [requestedJoinCode]);
      if (existingCode) {
        return res.status(409).json({ error: "Join code already in use" });
      }
    }

    const joinCode = await ensureUniqueJoinCode({
      db,
      desiredJoinCode: requestedJoinCode,
      churchName: name,
    });
    const columns = [
      "name",
      "join_code",
      "logo_url",
      "admin_portal_settings",
      ...CHURCH_PROFILE_DETAIL_FIELDS.map((field) => field.column),
    ];
    const params = [
      name,
      joinCode,
      logoUrl || null,
      JSON.stringify({ serviceSchedule }),
      ...CHURCH_PROFILE_DETAIL_FIELDS.map((field) => normalizeChurchProfileText(req.body?.[field.key], field.maxLen) || null),
    ];
    const values = params.map((_, index) => `$${index + 1}`).join(", ");
    const church = await db.one(
      `insert into churches (${columns.join(", ")})
       values (${values})
       returning ${CHURCH_PROFILE_SELECT_COLUMNS}`,
      params
    );
    await ensureRequiredChurchFunds(church.id);

    await db.none("update members set church_id=$1, updated_at=now() where id=$2", [church.id, req.user.id]);
    const freshMember = await fetchMember(req.user.id);
    const profile = toProfile(freshMember);

    return res.status(201).json({
      ...toOrganizationPayload(church),
      member: profile,
      profile,
    });
  } catch (err) {
    if (isUniqueViolation(err)) {
      return res.status(409).json({ error: "Join code already in use" });
    }
    console.error("[church/create]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.patch("/church/me", requireAdmin, async (req, res) => {
  try {
    const member = await fetchMember(req.user.id);
    if (!member?.church_id) {
      return res.status(404).json({ error: "No church assigned" });
    }

    const updates = [];
    const params = [];
    let savedServiceSchedule = null;
    let idx = 1;

    if (typeof req.body?.name === "string") {
      const name = req.body.name.trim();
      if (!name) return res.status(400).json({ error: "Church name is required" });
      updates.push(`name = $${idx++}`);
      params.push(name);
    }

    if (typeof req.body?.joinCode !== "undefined") {
      const joinCode = normalizeJoinCode(req.body.joinCode);
      if (!joinCode) return res.status(400).json({ error: "Join code is required" });
      updates.push(`join_code = $${idx++}`);
      params.push(joinCode);
    }

    if (typeof req.body?.logoUrl !== "undefined") {
      const logoUrl = String(req.body.logoUrl || "").trim();
      if (!logoUrl) return res.status(400).json({ error: "Church logo is required" });
      updates.push(`logo_url = $${idx++}`);
      params.push(logoUrl);
    }

    for (const field of CHURCH_PROFILE_DETAIL_FIELDS) {
      if (typeof req.body?.[field.key] === "undefined") continue;
      updates.push(`${field.column} = nullif($${idx++}, '')`);
      params.push(normalizeChurchProfileText(req.body[field.key], field.maxLen));
    }

    if (Object.prototype.hasOwnProperty.call(req.body || {}, "serviceSchedule")) {
      let serviceSchedule = [];
      try {
        serviceSchedule = normalizeChurchServiceSchedule(req.body.serviceSchedule, { requireOne: true });
      } catch (err) {
        return res.status(400).json({ error: err?.message || "Add at least one weekly service time." });
      }
      updates.push(
        `admin_portal_settings = jsonb_set(coalesce(admin_portal_settings, '{}'::jsonb), '{serviceSchedule}', $${idx++}::jsonb, true)`
      );
      params.push(JSON.stringify(serviceSchedule));
      savedServiceSchedule = serviceSchedule;
    }

    if (!updates.length) {
      return res.status(400).json({ error: "No updates supplied" });
    }

    params.push(member.church_id);
    const church = await db.one(
      `update churches
       set ${updates.join(", ")}
       where id = $${idx}
       returning ${CHURCH_PROFILE_SELECT_COLUMNS}`,
      params
    );
    if (savedServiceSchedule) {
      await syncUpcomingAutoCreatedChurchServices(member.church_id, savedServiceSchedule);
    }

    return res.json(toOrganizationPayload(church));
  } catch (err) {
    if (isUniqueViolation(err)) {
      return res.status(409).json({ error: "Join code already in use" });
    }
    console.error("[church/update]", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

export { handleGetMe, fetchMember, toProfile, isAdminRole, touchMemberLastActive };
export default router;
