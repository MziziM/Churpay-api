import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedCodeEmail } from "./email-branding.js";
import { sendWhatsAppContentViaTwilio } from "./messaging-twilio.js";
import {
  createVerificationChallenge,
  verificationCodeMatches,
  verificationExpired,
  verificationTokenMatches,
} from "./email-verification.js";

const LOGIN_2FA_COLUMNS = [
  "id",
  "role",
  "member_id",
  "email",
  "code_hash",
  "token_hash",
  "attempts",
  "max_attempts",
  "expires_at",
  "consumed_at",
  "updated_at",
];
const UUID_REGEX = /^[0-9a-fA-F-]{36}$/;

let loginTwoFactorSupportPromise = null;

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function normalizeEmail(value) {
  if (!value) return null;
  const normalized = String(value).trim().toLowerCase();
  return normalized || null;
}

function normalizeWhatsAppPhone(value) {
  let phone = String(value || "").trim().replace(/\s+/g, "").replace(/[()-]/g, "");
  if (phone.toLowerCase().startsWith("whatsapp:")) phone = phone.slice("whatsapp:".length);
  if (phone.startsWith("+")) return phone;
  if (/^0\d{9}$/.test(phone)) return `+27${phone.slice(1)}`;
  if (/^27\d{9}$/.test(phone)) return `+${phone}`;
  return phone || null;
}

function maskPhone(value) {
  const normalized = normalizeWhatsAppPhone(value);
  if (!normalized) return "";
  const digits = normalized.replace(/\D/g, "");
  if (digits.length <= 5) return normalized;
  return `${normalized.slice(0, normalized.length - 7)}***${normalized.slice(-4)}`;
}

function parsePositiveInt(value, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return fallback;
  return Math.floor(n);
}

export function adminTwoFactorEnabled() {
  return parseBool(process.env.ADMIN_LOGIN_2FA_ENABLED, true);
}

export function superTwoFactorEnabled() {
  return parseBool(process.env.SUPER_LOGIN_2FA_ENABLED, true);
}

export async function supportsLoginTwoFactor() {
  if (!loginTwoFactorSupportPromise) {
    loginTwoFactorSupportPromise = (async () => {
      const rows = await db.any(
        `
        select column_name
        from information_schema.columns
        where table_schema = 'public' and table_name = 'auth_login_challenges'
        `
      );
      const columns = new Set(rows.map((row) => row.column_name));
      return LOGIN_2FA_COLUMNS.every((name) => columns.has(name));
    })().catch((err) => {
      loginTwoFactorSupportPromise = null;
      throw err;
    });
  }
  return loginTwoFactorSupportPromise;
}

export function maskEmail(email) {
  const normalized = normalizeEmail(email);
  if (!normalized) return "";
  const [local, domain] = normalized.split("@");
  if (!domain) return normalized;
  const visible = local.length <= 2 ? local[0] || "*" : `${local.slice(0, 2)}***`;
  return `${visible}@${domain}`;
}

function twoFactorTtlMinutes() {
  return parsePositiveInt(process.env.LOGIN_2FA_TTL_MINUTES, 15);
}

function twoFactorMaxAttempts() {
  return parsePositiveInt(process.env.LOGIN_2FA_MAX_ATTEMPTS, 5);
}

function roleLabel(role) {
  return role === "super" ? "super admin" : "admin";
}

function loginTwoFactorWhatsAppEnabled() {
  return parseBool(process.env.LOGIN_2FA_WHATSAPP_ENABLED, false);
}

function superTwoFactorPhone() {
  return normalizeWhatsAppPhone(process.env.LOGIN_2FA_WHATSAPP_SUPER_PHONE || process.env.SUPER_ADMIN_PHONE);
}

// A super challenge raised for a sales rep: resend to the rep's own number, never the owner's fallback.
async function salesRepTwoFactorPhone(email) {
  try {
    const row = await db.oneOrNone("select phone from sales_reps where lower(email) = lower($1) limit 1", [email]);
    return row ? { phone: normalizeWhatsAppPhone(row.phone) } : null;
  } catch (err) {
    if (err?.code === "42P01") return null;
    throw err;
  }
}

async function memberTwoFactorPhone(memberId) {
  if (!memberId) return null;
  // A church login (admin@ the church) has no phone of its own: its code goes by WhatsApp to the person using it
  // (founder 2026-10-14: 'when admin tries to login with 2fa it says invalid' — NewLife's code went to the church
  // inbox only, and the WhatsApp codes on the phone were old ones)
  const row = await db.oneOrNone(
    `select coalesce(case when m.account_type = 'OFFICE' then u.phone end, m.phone) as phone
       from members m left join members u on u.id = m.used_by_member_pk and u.deleted_at is null
      where m.id = $1 limit 1`,
    [memberId]
  );
  return normalizeWhatsAppPhone(row?.phone);
}

async function sendLoginTwoFactorWhatsApp({ role, phone, code, ownPhoneOnly = false }) {
  if (!loginTwoFactorWhatsAppEnabled()) return null;
  // The super fallback number is the owner's. A sales rep's code must never land there, so their sign-in passes
  // ownPhoneOnly and goes to their own number or to email alone.
  const target = normalizeWhatsAppPhone(phone || (role === "super" && !ownPhoneOnly ? superTwoFactorPhone() : null));
  if (!target) return null;

  const result = await sendWhatsAppContentViaTwilio({
    to: target,
    templateKey: "otp_code",
    vars: { code },
  });
  if (!result?.ok) {
    console.warn("[login-2fa] WhatsApp OTP delivery skipped", result?.error || "unknown error");
    return null;
  }
  return { phone: target, phoneMasked: maskPhone(target), providerMessageId: result.providerMessageId || null };
}

export async function issueLoginTwoFactorChallenge({ role, memberId = null, identifier = "", email, phone = null, recipientName = "", ownPhoneOnly = false }) {
  const normalizedRole = String(role || "").toLowerCase();
  if (normalizedRole !== "admin" && normalizedRole !== "super") {
    throw new Error("Invalid two-factor role");
  }

  const normalizedEmail = normalizeEmail(email);
  if (!normalizedEmail) {
    throw new Error("Two-factor sign-in requires an email address");
  }

  if (!(await supportsLoginTwoFactor())) {
    throw new Error("Two-factor sign-in upgrade in progress. Please retry shortly.");
  }

  const challenge = createVerificationChallenge();
  const expiresAt = new Date(Date.now() + twoFactorTtlMinutes() * 60 * 1000);
  const maxAttempts = twoFactorMaxAttempts();

  await db.none(
    `
    update auth_login_challenges
    set consumed_at = now(), updated_at = now()
    where role = $1
      and consumed_at is null
      and (
        ($2::uuid is not null and member_id = $2::uuid)
        or ($2::uuid is null and lower(email) = lower($3))
      )
    `,
    [normalizedRole, memberId, normalizedEmail]
  );

  const inserted = await db.one(
    `
    insert into auth_login_challenges (
      role, member_id, identifier, email, code_hash, token_hash, attempts, max_attempts, expires_at, created_at, updated_at
    ) values (
      $1, $2, nullif($3, ''), $4, $5, $6, 0, $7, $8, now(), now()
    )
    returning id, role, email, expires_at
    `,
    [normalizedRole, memberId, String(identifier || "").trim(), normalizedEmail, challenge.codeHash, challenge.tokenHash, maxAttempts, expiresAt]
  );

  const emailPayload = buildBrandedCodeEmail({
    subject: `Your Churpay ${roleLabel(normalizedRole)} sign-in code`,
    recipientName: recipientName || "there",
    headline: "Sign-In Security Check",
    intro: `Use this code to complete your ${roleLabel(normalizedRole)} sign-in.`,
    code: challenge.code,
    expiresAt: expiresAt.toISOString(),
    statusPill: `${roleLabel(normalizedRole)} 2FA`,
    details: [["Role", roleLabel(normalizedRole)]],
    notes: ["If you did not request this code, ignore this email."],
    // no button: the code is typed on the sign-in page already open; "Open Churpay" only opened the website
  });

  const delivery = await sendEmail({ to: normalizedEmail, ...emailPayload });
  const whatsappDelivery = await sendLoginTwoFactorWhatsApp({
    role: normalizedRole,
    phone: phone || (memberId ? await memberTwoFactorPhone(memberId) : null),
    code: challenge.code,
    ownPhoneOnly,
  });

  return {
    challengeId: inserted.id,
    role: inserted.role,
    channel: whatsappDelivery ? "email_whatsapp" : "email",
    email: inserted.email,
    emailMasked: maskEmail(inserted.email),
    whatsappMasked: whatsappDelivery?.phoneMasked || null,
    expiresAt: expiresAt.toISOString(),
    provider: delivery?.provider || "log",
  };
}

export async function resendLoginTwoFactorChallenge({ challengeId, role }) {
  const normalizedRole = String(role || "").toLowerCase();
  if (normalizedRole !== "admin" && normalizedRole !== "super") {
    throw new Error("Invalid two-factor role");
  }

  const normalizedChallengeId = String(challengeId || "").trim();
  if (!normalizedChallengeId) {
    return { ok: false, status: 400, code: "TWO_FACTOR_CHALLENGE_REQUIRED", error: "Two-factor challenge is required." };
  }
  if (!UUID_REGEX.test(normalizedChallengeId)) {
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID", error: "Invalid two-factor challenge. Please sign in again." };
  }

  if (!(await supportsLoginTwoFactor())) {
    return { ok: false, status: 503, code: "TWO_FACTOR_UPGRADE", error: "Two-factor sign-in upgrade in progress. Please retry shortly." };
  }

  const row = await db.oneOrNone(
    `
    select id, role, member_id, identifier, email, consumed_at, expires_at
    from auth_login_challenges
    where id = $1::uuid and role = $2
    `,
    [normalizedChallengeId, normalizedRole]
  );

  if (!row || row.consumed_at) {
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID", error: "Invalid two-factor challenge. Please sign in again." };
  }
  if (verificationExpired(row.expires_at)) {
    return { ok: false, status: 400, code: "TWO_FACTOR_EXPIRED", error: "Two-factor code has expired. Please sign in again." };
  }

  const salesRep = normalizedRole === "super" ? await salesRepTwoFactorPhone(row.email) : null;
  const challenge = await issueLoginTwoFactorChallenge({
    role: normalizedRole,
    memberId: row.member_id || null,
    identifier: row.identifier || row.email || "",
    email: row.email,
    phone: salesRep ? salesRep.phone : row.member_id ? await memberTwoFactorPhone(row.member_id) : null,
    recipientName: "there",
    ownPhoneOnly: !!salesRep,
  });

  return { ok: true, challenge };
}

export async function verifyLoginTwoFactorChallenge({ challengeId, role, code, token }) {
  const normalizedRole = String(role || "").toLowerCase();
  if (normalizedRole !== "admin" && normalizedRole !== "super") {
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID_ROLE", error: "Invalid two-factor role." };
  }

  const normalizedChallengeId = String(challengeId || "").trim();
  const normalizedCode = typeof code === "string" ? code.trim() : "";
  const normalizedToken = typeof token === "string" ? token.trim() : "";

  if (!normalizedChallengeId) {
    return { ok: false, status: 400, code: "TWO_FACTOR_CHALLENGE_REQUIRED", error: "Two-factor challenge is required." };
  }
  if (!normalizedCode && !normalizedToken) {
    return { ok: false, status: 400, code: "TWO_FACTOR_CODE_REQUIRED", error: "Two-factor code is required." };
  }
  if (!UUID_REGEX.test(normalizedChallengeId)) {
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID", error: "Invalid two-factor challenge." };
  }

  if (!(await supportsLoginTwoFactor())) {
    return { ok: false, status: 503, code: "TWO_FACTOR_UPGRADE", error: "Two-factor sign-in upgrade in progress. Please retry shortly." };
  }

  const row = await db.oneOrNone(
    `
    select
      id,
      role,
      member_id,
      email,
      code_hash,
      token_hash,
      attempts,
      max_attempts,
      expires_at,
      consumed_at
    from auth_login_challenges
    where id = $1::uuid and role = $2
    `,
    [normalizedChallengeId, normalizedRole]
  );

  if (!row) {
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID", error: "Invalid two-factor challenge." };
  }
  if (row.consumed_at) {
    return { ok: false, status: 400, code: "TWO_FACTOR_ALREADY_USED", error: "This two-factor code has already been used." };
  }
  if (verificationExpired(row.expires_at)) {
    return { ok: false, status: 400, code: "TWO_FACTOR_EXPIRED", error: "Two-factor code has expired. Please sign in again." };
  }
  if (Number(row.attempts || 0) >= Number(row.max_attempts || 5)) {
    return { ok: false, status: 429, code: "TWO_FACTOR_ATTEMPTS_EXCEEDED", error: "Too many failed attempts. Please sign in again." };
  }

  const codeOk = normalizedCode ? verificationCodeMatches(normalizedCode, row.code_hash) : false;
  const tokenOk = normalizedToken ? verificationTokenMatches(normalizedToken, row.token_hash) : false;

  if (!codeOk && !tokenOk) {
    await db.none(
      `
      update auth_login_challenges
      set attempts = attempts + 1, updated_at = now()
      where id = $1::uuid
      `,
      [row.id]
    );
    return { ok: false, status: 400, code: "TWO_FACTOR_INVALID_CODE", error: "That code is not right. Use the newest code we sent: every sign-in and Resend sends a new one." };
  }

  const consumed = await db.oneOrNone(
    `
    update auth_login_challenges
    set consumed_at = now(), updated_at = now()
    where id = $1::uuid and consumed_at is null
    returning id, role, member_id, email
    `,
    [row.id]
  );

  if (!consumed) {
    return { ok: false, status: 400, code: "TWO_FACTOR_ALREADY_USED", error: "This two-factor code has already been used." };
  }

  return {
    ok: true,
    challenge: {
      id: consumed.id,
      role: consumed.role,
      memberId: consumed.member_id || null,
      email: consumed.email || null,
    },
  };
}
