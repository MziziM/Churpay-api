import jwt from "jsonwebtoken";
import bcrypt from "bcryptjs";
import crypto from "node:crypto";
import { db } from "./db.js";
import { accountClosedError, signInClosedFor } from "./member-departures-rules.js";

const isProduction = process.env.NODE_ENV === "production";
const JWT_SECRET = process.env.JWT_SECRET || (isProduction ? null : "churpay-dev-insecure-secret-change-me");
if (!JWT_SECRET) {
  throw new Error("JWT_SECRET is required in production");
}

if (!process.env.JWT_SECRET) {
  console.warn("[auth] JWT_SECRET missing; using insecure development fallback secret");
}

// SALES is a sales rep. It is the narrowest role: `requireSuperAdmin` refuses it outright, so a rep reaches only the
// routes that name SALES through `requireSuperRole(...)` (the Growth › CRM ones) and nothing about a church's money.
const SUPER_ROLE_VALUES = new Set(["OWNER", "SUPPORT", "SALES", "ACCOUNTANT", "HR", "STANDBY"]);
// The narrow roles: each is refused by every super route that does not name it (founder 2026-10-08: staff roles).
export const LIMITED_SUPER_ROLES = new Set(["SALES", "ACCOUNTANT", "HR", "STANDBY"]);

export function normalizeSuperRole(value) {
  const role = String(value || "")
    .trim()
    .toUpperCase();
  return SUPER_ROLE_VALUES.has(role) ? role : "OWNER";
}

export function signSuperToken(email, superRole = "OWNER") {
  return jwt.sign({ role: "super", email, superRole: normalizeSuperRole(superRole) }, JWT_SECRET, { expiresIn: "12h" });
}

export function getSuperAdminConfig() {
  return {
    email: String(process.env.SUPER_ADMIN_EMAIL || "").toLowerCase().trim(),
    passwordHash: String(process.env.SUPER_ADMIN_PASSWORD_HASH || ""),
    // For backward compatibility: support plain password in dev, but warn
    password: String(process.env.SUPER_ADMIN_PASSWORD || ""),
  };
}

function isMissingSuperAdminCredentialTable(err) {
  const code = String(err?.code || "").trim();
  if (code === "42P01") return true;
  const message = String(err?.message || "").toLowerCase();
  return message.includes("super_admin_credentials") && message.includes("does not exist");
}

export async function loadStoredSuperAdminCredential(email) {
  const normalizedEmail = String(email || "").toLowerCase().trim();
  if (!normalizedEmail) return null;
  try {
    return await db.oneOrNone(
      `
      select
        lower(email) as email,
        password_hash as "passwordHash",
        coalesce(super_role, 'OWNER') as "superRole"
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
          'OWNER' as "superRole"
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

export async function persistSuperAdminPasswordHash(email, passwordHash) {
  const normalizedEmail = String(email || "").toLowerCase().trim();
  const normalizedHash = String(passwordHash || "").trim();
  if (!normalizedEmail) throw new Error("Super admin email is required");
  if (!normalizedHash) throw new Error("Super admin password hash is required");

  try {
    await db.none(
      `
      insert into super_admin_credentials (
        email,
        password_hash,
        reset_token_hash,
        reset_code_hash,
        reset_expires_at,
        reset_sent_at,
        reset_used_at,
        super_role,
        created_at,
        updated_at
      )
      values ($1, $2, null, null, null, null, null, 'OWNER', now(), now())
      on conflict (email) do update
      set
        password_hash = excluded.password_hash,
        updated_at = now()
      `,
      [normalizedEmail, normalizedHash]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    await db.none(
      `
      insert into super_admin_credentials (
        email,
        password_hash,
        reset_token_hash,
        reset_code_hash,
        reset_expires_at,
        reset_sent_at,
        reset_used_at,
        created_at,
        updated_at
      )
      values ($1, $2, null, null, null, null, null, now(), now())
      on conflict (email) do update
      set
        password_hash = excluded.password_hash,
        updated_at = now()
      `,
      [normalizedEmail, normalizedHash]
    );
  }
}

export async function getResolvedSuperAdminConfig() {
  const config = getSuperAdminConfig();
  const stored = await loadStoredSuperAdminCredential(config.email);
  if (stored?.passwordHash) {
    return {
      email: stored.email || config.email,
      passwordHash: stored.passwordHash,
      superRole: normalizeSuperRole(stored.superRole),
      password: "",
    };
  }
  return { ...config, superRole: "OWNER" };
}

// A session for a super credential that has already proven who it is another way (a passkey, 2026-10-09): the same
// role and switched-off checks as a password sign-in, without the password.
export async function superSessionForEmail(email) {
  const normalizedEmail = String(email || "").toLowerCase().trim();
  if (!normalizedEmail) return { ok: false, status: 401, error: "Invalid credentials" };
  const stored = await loadStoredSuperAdminCredential(normalizedEmail);
  const config = stored?.passwordHash ? { email: stored.email, superRole: normalizeSuperRole(stored.superRole) } : await getResolvedSuperAdminConfig();
  if (!config?.email || normalizedEmail !== String(config.email).toLowerCase()) return { ok: false, status: 401, error: "Invalid credentials" };
  const superRole = normalizeSuperRole(config.superRole);
  let salesRep = null;
  if (superRole === "SALES") {
    salesRep = await loadSalesRepForSignIn(config.email);
    if (!salesRep?.active) return { ok: false, status: 401, error: "Invalid credentials" };
  } else if (LIMITED_SUPER_ROLES.has(superRole)) {
    salesRep = await db.oneOrNone(`select full_name as "fullName", phone, active from company_staff where lower(email) = lower($1) and role = $2`, [config.email, superRole]);
    if (!salesRep?.active) return { ok: false, status: 401, error: "Invalid credentials" };
  }
  return {
    ok: true,
    token: signSuperToken(config.email, superRole),
    profile: { role: "super", superRole, email: config.email, fullName: superProfileName(superRole, salesRep) },
  };
}

export async function authenticateSuperAdmin(identifier, password) {
  const normalizedIdentifier = String(identifier || "").toLowerCase().trim();
  const normalizedPassword = String(password || "");

  if (!normalizedIdentifier || !normalizedPassword) {
    return { ok: false, status: 400, error: "Missing credentials" };
  }

  const storedForIdentifier = await loadStoredSuperAdminCredential(normalizedIdentifier);
  const config = storedForIdentifier?.passwordHash
    ? {
        email: storedForIdentifier.email,
        passwordHash: storedForIdentifier.passwordHash,
        superRole: normalizeSuperRole(storedForIdentifier.superRole),
        password: "",
      }
    : await getResolvedSuperAdminConfig();
  if (!config.email) {
    return { ok: false, status: 500, error: "Super admin not configured" };
  }

  if (normalizedIdentifier !== config.email) {
    return { ok: false, status: 401, error: "Invalid credentials" };
  }

  // Prefer bcrypt hash if available (secure)
  if (config.passwordHash) {
    const match = await bcrypt.compare(normalizedPassword, config.passwordHash).catch(() => false);
    if (!match) {
      return { ok: false, status: 401, error: "Invalid credentials" };
    }
  } else if (config.password) {
    if (normalizedPassword !== config.password) {
      return { ok: false, status: 401, error: "Invalid credentials" };
    }
    try {
      const migratedHash = await bcrypt.hash(normalizedPassword, 10);
      await persistSuperAdminPasswordHash(config.email, migratedHash);
      if (isProduction) {
        console.warn("[auth] Migrated super admin auth from plain env password to stored bcrypt hash");
      }
    } catch (err) {
      console.error("[auth] failed to persist migrated super admin password hash", err?.message || err, err?.stack);
    }
  } else {
    return { ok: false, status: 500, error: "Super admin not configured" };
  }

  const superRole = normalizeSuperRole(config.superRole);
  let salesRep = null;
  if (superRole === "SALES") {
    salesRep = await loadSalesRepForSignIn(config.email);
    // A rep who has left keeps a credentials row (their leads still name them) but can no longer sign in.
    if (!salesRep?.active) return { ok: false, status: 401, error: "Invalid credentials" };
  } else if (LIMITED_SUPER_ROLES.has(superRole)) {
    // an accountant, HR person or standby person: switched off in Admin › Staff access means no sign-in
    salesRep = await db.oneOrNone(`select full_name as "fullName", phone, active from company_staff where lower(email) = lower($1) and role = $2`, [config.email, superRole]).catch(() => null);
    if (!salesRep?.active) return { ok: false, status: 401, error: "Invalid credentials" };
  }

  return {
    ok: true,
    token: signSuperToken(config.email, superRole),
    profile: {
      role: "super",
      superRole,
      email: config.email,
      fullName: superProfileName(superRole, salesRep),
    },
    twoFactorPhone: salesRep?.phone || null,
  };
}

export function superProfileName(superRole, salesRep = null) {
  const role = normalizeSuperRole(superRole);
  if (role === "SALES") return String(salesRep?.fullName || "").trim() || "Sales";
  if (LIMITED_SUPER_ROLES.has(role)) return String(salesRep?.fullName || "").trim() || ({ ACCOUNTANT: "Accountant", HR: "HR", STANDBY: "Standby" }[role]);
  return role === "SUPPORT" ? "Support Admin" : "Super Admin";
}

export async function loadSalesRepForSignIn(email) {
  const normalizedEmail = String(email || "").toLowerCase().trim();
  if (!normalizedEmail) return null;
  try {
    return await db.oneOrNone(
      `select id, lower(email) as email, full_name as "fullName", phone, active from sales_reps where lower(email) = $1 limit 1`,
      [normalizedEmail]
    );
  } catch (err) {
    if (err?.code === "42P01") return null;
    throw err;
  }
}

const ACCOUNT_TYPE_VALUES = new Set(["PERSONAL", "DEVICE"]);
const DEVICE_MODE_VALUES = new Set(["DOOR", "KIDS", "VISITOR", "CARD"]);

function normalizeRoleKey(value) {
  return String(value || "")
    .trim()
    .toLowerCase();
}

export function normalizeAccountType(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (!key) return null;
  if (!ACCOUNT_TYPE_VALUES.has(key)) return null;
  return key;
}

export function normalizeDeviceMode(value) {
  const key = String(value || "")
    .trim()
    .toUpperCase();
  if (!key) return null;
  if (!DEVICE_MODE_VALUES.has(key)) return null;
  return key;
}

export function buildAccountCapabilities(member) {
  const accountType = normalizeAccountType(member?.account_type || member?.accountType);
  const deviceMode = normalizeDeviceMode(member?.device_mode || member?.deviceMode);
  const roleKey = normalizeRoleKey(member?.role);
  return {
    kioskMode: accountType === "DEVICE",
    deviceMode: deviceMode || null,
    pastorDashboardRead: roleKey === "pastor",
  };
}

// Short-lived opaque token for the iOS app → web giving handoff. Carries only ids —
// the web side exchanges it server-side for prefill, so no personal data rides the URL.
export function signGivingHandoffToken({ memberId, churchId }) {
  return jwt.sign({ purpose: "giving-handoff", memberId, churchId }, JWT_SECRET, { expiresIn: "10m" });
}

export function verifyGivingHandoffToken(token) {
  try {
    const payload = jwt.verify(String(token || "").trim(), JWT_SECRET);
    if (!payload || payload.purpose !== "giving-handoff" || !payload.memberId) return null;
    return payload;
  } catch (_err) {
    return null;
  }
}

// The Churpay pass QR. Carries only the member id and lives 15 minutes, so a photo of someone's pass stops working
// before it is useful; the app fetches a fresh one each time the pass is opened. A kiosk exchanges it server-side.
export function signChurpayPassToken({ memberId }) {
  return jwt.sign({ purpose: "churpay-pass", memberId }, JWT_SECRET, { expiresIn: "15m" });
}

export function verifyChurpayPassToken(token) {
  try {
    const payload = jwt.verify(String(token || "").trim(), JWT_SECRET);
    if (!payload || payload.purpose !== "churpay-pass" || !payload.memberId) return null;
    return payload;
  } catch (_err) {
    return null;
  }
}

export async function signUserToken(member, { expectedSessionVersion } = {}) {
  // Always issue current authority, even when a caller used a partial profile query.
  const current = await loadActiveTokenMember(member?.id);
  if (!current || current.deleted_at) throw new Error("Account unavailable");
  // every sign-in (password, Google, Apple, passkey, two-factor, biometric refresh) gets its key here: a person their
  // church marked as deceased gets none (403 ACCOUNT_CLOSED, not 401). Returning them to members lifts it.
  if (await signInClosedFor(db, current)) throw accountClosedError();
  if (expectedSessionVersion !== undefined && Number(current.session_version || 0) !== Number(expectedSessionVersion)) {
    throw Object.assign(new Error("Your session has ended. Please sign in again."), { code: "SESSION_REVOKED", status: 401 });
  }
  member = { ...member, ...current };
  const accountType = normalizeAccountType(member?.account_type || member?.accountType);
  const deviceMode = normalizeDeviceMode(member?.device_mode || member?.deviceMode);
  const organizationId = member?.organization_id || member?.organizationId || member?.church_id || member?.churchId || null;
  const capabilities = buildAccountCapabilities({
    ...member,
    account_type: accountType,
    device_mode: deviceMode,
  });
  const payload = {
    id: member.id,
    sessionVersion: Number(member.session_version || 0),
    role: member.role || "member",
    church_id: member.church_id || member?.churchId || organizationId || null,
    churchId: member.churchId || member?.church_id || organizationId || null,
    organization_id: organizationId || null,
    organizationId: organizationId || null,
    phone: member.phone || null,
    email: member.email || null,
    username: member.username || null,
    fullName: member.full_name || member.fullName || null,
    accountType: accountType || null,
    deviceMode: deviceMode || null,
    capabilities,
  };
  return jwt.sign(payload, JWT_SECRET, { expiresIn: "12h" });
}

// How long after issue an access token may still be exchanged for a fresh one.
// Access tokens live 12h, but biometric unlock re-presents a stored (often expired)
// token to mint a new one. We accept an expired token as long as it was originally
// issued within this window — each refresh resets the window for active users, while
// an inactive device is forced back to password login after this many days.
const REFRESH_WINDOW_DAYS = Math.max(1, Number(process.env.AUTH_REFRESH_WINDOW_DAYS || 30));

// Verify a member access token for the purpose of refreshing it. The signature must be
// valid (so it is a token we issued and was not tampered with), but expiration is allowed
// — that is the whole point of refresh. Throws with a stable `code` on any failure.
export function verifyRefreshableUserToken(token) {
  const raw = String(token || "").trim();
  if (!raw) {
    const err = new Error("Missing token");
    err.code = "MISSING_REFRESH_TOKEN";
    throw err;
  }
  let payload;
  try {
    payload = jwt.verify(raw, JWT_SECRET, { ignoreExpiration: true });
  } catch (_e) {
    const err = new Error("Invalid token");
    err.code = "INVALID_REFRESH_TOKEN";
    throw err;
  }
  if (!payload || !payload.id) {
    const err = new Error("Invalid token");
    err.code = "INVALID_REFRESH_TOKEN";
    throw err;
  }
  const issuedAt = Number(payload.iat || 0);
  if (issuedAt > 0) {
    const ageSeconds = Math.floor(Date.now() / 1000) - issuedAt;
    if (ageSeconds > REFRESH_WINDOW_DAYS * 24 * 60 * 60) {
      const err = new Error("Session too old to refresh");
      err.code = "REFRESH_WINDOW_EXPIRED";
      throw err;
    }
  }
  return payload;
}

function extractAuthToken(authHeader) {
  const raw = String(authHeader || "").trim();
  if (!raw) return "";

  const bearerMatch = raw.match(/^bearer\s+(.+)$/i);
  if (bearerMatch) {
    return String(bearerMatch[1] || "")
      .trim()
      .replace(/\s+/g, "");
  }

  if (!/\s/.test(raw)) return raw;
  const parts = raw.split(/\s+/).filter(Boolean);
  return String(parts[1] || "").trim();
}

async function loadActiveTokenMember(memberId) {
  const id = String(memberId || "").trim();
  if (!id) return null;
  return db.oneOrNone("select * from members where id=$1 limit 1", [id]);
}

// Signing out ends that one sign-in on the server (2026-11-27 break test: after Sign out the key still opened the
// church's data, and could be renewed for 30 days). Only the key's fingerprint is kept. Other devices stay signed in.
const tokenFingerprint = (token) => crypto.createHash("sha256").update(String(token || "").trim()).digest("hex");
export async function signOutToken(token) {
  const raw = String(token || "").trim();
  if (!raw) return false;
  let payload;
  try { payload = jwt.verify(raw, JWT_SECRET, { ignoreExpiration: true }); } catch { return false; }
  const issued = Number(payload?.iat || 0) || Math.floor(Date.now() / 1000);
  const until = new Date(Math.max(issued + REFRESH_WINDOW_DAYS * 86400, Number(payload?.exp || 0)) * 1000 + 86400000);
  await db.none("insert into signed_out_tokens (token_hash, expires_at) values ($1, $2) on conflict (token_hash) do nothing", [tokenFingerprint(raw), until]);
  if (Math.random() < 0.02) db.none("delete from signed_out_tokens where expires_at < now()").catch(() => {});
  return true;
}
export async function isTokenSignedOut(token) {
  const raw = String(token || "").trim();
  if (!raw) return false;
  try { return Boolean(await db.oneOrNone("select 1 from signed_out_tokens where token_hash = $1", [tokenFingerprint(raw)])); }
  catch (err) { if (err?.code === "42P01") return false; throw err; } // table not there yet: nothing has been signed out
}

export async function loadValidSessionMember(payload, token = "") {
  if (token && (await isTokenSignedOut(token))) return null;
  const member = await loadActiveTokenMember(payload?.id);
  if (!member || member.deleted_at) return null;
  // Existing tokens without a version work only until the first security change.
  if (Number(payload?.sessionVersion || 0) !== Number(member.session_version || 0)) return null;
  return member;
}

export async function requireAuth(req, res, next) {
  try {
    const token = extractAuthToken(req.headers["authorization"]);
    if (!token) return res.status(401).json({ error: "Missing token" });
    const payload = jwt.verify(token, JWT_SECRET);
    if (!payload || !payload.id) return res.status(401).json({ error: "Unauthorized" });
    const activeMember = await loadValidSessionMember(payload, token);
    if (!activeMember) return res.status(401).json({ error: "Your session has ended. Please sign in again.", code: "SESSION_REVOKED" });
    const organizationId = activeMember.organization_id || activeMember.church_id || null;
    req.user = {
      ...payload,
      role: activeMember.role || "member",
      church_id: activeMember.church_id || organizationId,
      churchId: activeMember.church_id || organizationId,
      organization_id: organizationId,
      organizationId,
      accountType: normalizeAccountType(activeMember.account_type),
      deviceMode: normalizeDeviceMode(activeMember.device_mode),
      capabilities: buildAccountCapabilities(activeMember),
    };
    return next();
  } catch (e) {
    return res.status(401).json({ error: "Unauthorized" });
  }
}

export function requireAdmin(req, res, next) {
  return requireAuth(req, res, () => {
    if (req.user?.role !== "admin" && req.user?.role !== "super") {
      return res.status(403).json({ error: "Admin only" });
    }
    return next();
  });
}

export function requireStaff(req, res, next) {
  return requireAuth(req, res, () => {
    const role = String(req.user?.role || "").toLowerCase();
    const isVolunteerRole = ["volunteer", "usher", "teacher"].includes(role);
    const accountType = normalizeAccountType(req.user?.accountType || req.user?.account_type);
    const kioskMode = accountType === "DEVICE" || req.user?.capabilities?.kioskMode === true;
    if (
      role !== "admin" &&
      role !== "accountant" &&
      role !== "finance" &&
      role !== "pastor" &&
      role !== "kids_team" &&
      role !== "connect_group_leader" &&
      role !== "comms" &&
      role !== "volunteer" &&
      role !== "usher" &&
      role !== "teacher" &&
      role !== "secretary" &&
      role !== "super"
    ) {
      return res.status(403).json({ error: "Staff only" });
    }
    if (isVolunteerRole && !kioskMode) {
      return res.status(403).json({ error: "Staff only" });
    }
    return next();
  });
}

// An owner-portal sign-in on a request that does not need one (the church sign-up opened from Churches › Add a church,
// founder 2026-11-11): the owner's email when the bearer is a full super sign-in, otherwise null. Never throws.
export function superEmailFromRequest(req) {
  try {
    const token = extractAuthToken(req?.headers?.["authorization"]);
    if (!token) return null;
    const payload = jwt.verify(token, JWT_SECRET);
    if (!payload || payload.id || !payload.email || (payload.role !== "super" && payload.role !== "super_admin")) return null;
    const role = normalizeSuperRole(payload.superRole || payload.super_role);
    if (LIMITED_SUPER_ROLES.has(role) && role !== "SALES") return null;
    return String(payload.email).toLowerCase().trim() || null;
  } catch {
    return null;
  }
}

export function requireSuperAdmin(req, res, next) {
  return authenticateSuperRequest(req, res, next, { allowSales: false });
}

function authenticateSuperRequest(req, res, next, { allowSales = false, allowedRoles = null } = {}) {
  try {
    const token = extractAuthToken(req.headers["authorization"]);
    if (!token) return res.status(401).json({ error: "Missing token" });
    const payload = jwt.verify(token, JWT_SECRET);
    // Super tokens are signed by `signSuperToken()` and intentionally omit `id`.
    // Guard against privilege escalation if a member token is ever mis-issued with role "super".
    if (!payload || payload.id || !payload.email || (payload.role !== "super" && payload.role !== "super_admin")) {
      return res.status(403).json({ error: "Forbidden" });
    }
    payload.superRole = normalizeSuperRole(payload.superRole || payload.super_role);
    if (payload.superRole === "SALES" && !allowSales) {
      return res.status(403).json({ error: "Forbidden" });
    }
    if (LIMITED_SUPER_ROLES.has(payload.superRole) && payload.superRole !== "SALES" && !(allowedRoles && allowedRoles.has(payload.superRole))) {
      return res.status(403).json({ error: "Forbidden" });
    }
    req.superAdmin = payload;
    // Signed out in the browser means signed out here. If the lookup itself cannot run (no database), the key's own
    // checks above still stand, and the route behind this needs the database anyway.
    return isTokenSignedOut(token).catch(() => false).then((out) => {
      if (out) return res.status(401).json({ error: "Your session has ended. Please sign in again.", code: "SESSION_REVOKED" });
      attachSuperMutationAudit(req, res);
      return next();
    });
  } catch (e) {
    return res.status(401).json({ error: "Unauthorized" });
  }
}

function attachSuperMutationAudit(req, res) {
  const method = String(req?.method || "").toUpperCase();
  if (!["POST", "PUT", "PATCH", "DELETE"].includes(method)) return;
  if (req.__superMutationAuditAttached) return;
  req.__superMutationAuditAttached = true;
  res.on("finish", () => {
    if (res.statusCode >= 400) return;
    const actorEmail = String(req.superAdmin?.email || "").toLowerCase().trim() || "super-admin";
    const actorRole = normalizeSuperRole(req.superAdmin?.superRole);
    const path = String(req.originalUrl || req.url || "").split("?")[0] || "unknown";
    const userAgent = String(req.headers?.["user-agent"] || "").slice(0, 500) || null;
    db.none(
      `
      insert into super_audit_logs (
        actor_email,
        actor_role,
        action,
        target_type,
        target_id,
        metadata,
        ip_address,
        user_agent
      )
      values ($1,$2,$3,$4,$5,$6::jsonb,$7,$8)
      `,
      [
        actorEmail,
        actorRole,
        `${method} ${path}`,
        "super_api_route",
        path,
        JSON.stringify({ statusCode: res.statusCode }),
        String(req.ip || req.socket?.remoteAddress || "").trim() || null,
        userAgent,
      ]
    ).catch((err) => {
      if (err?.code !== "42P01" && err?.code !== "42703") {
        console.error("[super/audit] mutation write error", err?.message || err, err?.stack);
      }
    });
  });
}

export function requireSuperRole(...allowedRoles) {
  const allowed = new Set((allowedRoles || []).map(normalizeSuperRole));
  const allowSales = allowed.has("SALES");
  return (req, res, next) => {
    return authenticateSuperRequest(req, res, () => {
      const role = normalizeSuperRole(req.superAdmin?.superRole);
      if (!allowed.has(role)) {
        return res.status(403).json({ error: "Owner super admin access required" });
      }
      // staff (accountant, HR, standby): a sign-in lasts 12 hours, so switching someone off has to bite at once
      if (role === "ACCOUNTANT" || role === "HR" || role === "STANDBY") {
        return db.oneOrNone(`select active from company_staff where lower(email) = lower($1) and role = $2`, [req.superAdmin?.email, role])
          .then((row) => (row?.active ? next() : res.status(401).json({ error: "This account is switched off." })))
          .catch(() => res.status(401).json({ error: "This account is switched off." }));
      }
      return next();
    }, { allowSales, allowedRoles: allowed });
  };
}
