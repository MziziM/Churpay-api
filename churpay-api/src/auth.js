import jwt from "jsonwebtoken";

const isProduction = process.env.NODE_ENV === "production";
const JWT_SECRET = process.env.JWT_SECRET || (isProduction ? null : "churpay-dev-insecure-secret-change-me");
if (!JWT_SECRET) {
  throw new Error("JWT_SECRET is required in production");
}

if (!process.env.JWT_SECRET) {
  console.warn("[auth] JWT_SECRET missing; using insecure development fallback secret");
}

export function signSuperToken(email) {
  return jwt.sign({ role: "super", email }, JWT_SECRET, { expiresIn: "12h" });
}

export function getSuperAdminConfig() {
  return {
    email: String(process.env.SUPER_ADMIN_EMAIL || "").toLowerCase().trim(),
    password: String(process.env.SUPER_ADMIN_PASSWORD || ""),
  };
}

export function authenticateSuperAdmin(identifier, password) {
  const normalizedIdentifier = String(identifier || "").toLowerCase().trim();
  const normalizedPassword = String(password || "");

  if (!normalizedIdentifier || !normalizedPassword) {
    return { ok: false, status: 400, error: "Missing credentials" };
  }

  const config = getSuperAdminConfig();
  if (!config.email || !config.password) {
    return { ok: false, status: 500, error: "Super admin not configured" };
  }

  if (normalizedIdentifier !== config.email || normalizedPassword !== config.password) {
    return { ok: false, status: 401, error: "Invalid credentials" };
  }

  return {
    ok: true,
    token: signSuperToken(config.email),
    profile: { role: "super", email: config.email, fullName: "Super Admin" },
  };
}

const ACCOUNT_TYPE_VALUES = new Set(["PERSONAL", "DEVICE"]);
const DEVICE_MODE_VALUES = new Set(["DOOR", "KIDS", "VISITOR"]);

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

export function signUserToken(member) {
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
    role: member.role || "member",
    church_id: member.church_id || member?.churchId || organizationId || null,
    churchId: member.churchId || member?.church_id || organizationId || null,
    organization_id: organizationId || null,
    organizationId: organizationId || null,
    phone: member.phone || null,
    email: member.email || null,
    fullName: member.full_name || member.fullName || null,
    accountType: accountType || null,
    deviceMode: deviceMode || null,
    capabilities,
  };
  return jwt.sign(payload, JWT_SECRET, { expiresIn: "12h" });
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

export function requireAuth(req, res, next) {
  try {
    const token = extractAuthToken(req.headers["authorization"]);
    if (!token) return res.status(401).json({ error: "Missing token" });
    const payload = jwt.verify(token, JWT_SECRET);
    if (!payload || !payload.id) return res.status(401).json({ error: "Unauthorized" });
    const resolvedOrganizationId =
      payload?.organization_id || payload?.organizationId || payload?.church_id || payload?.churchId || null;
    if (!payload.church_id && resolvedOrganizationId) payload.church_id = resolvedOrganizationId;
    if (!payload.churchId && (payload.church_id || resolvedOrganizationId)) payload.churchId = payload.church_id || resolvedOrganizationId;
    if (!payload.organization_id && resolvedOrganizationId) payload.organization_id = resolvedOrganizationId;
    if (!payload.organizationId && resolvedOrganizationId) payload.organizationId = resolvedOrganizationId;
    req.user = payload;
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
      role !== "volunteer" &&
      role !== "usher" &&
      role !== "teacher" &&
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

export function requireSuperAdmin(req, res, next) {
  try {
    const token = extractAuthToken(req.headers["authorization"]);
    if (!token) return res.status(401).json({ error: "Missing token" });
    const payload = jwt.verify(token, JWT_SECRET);
    // Super tokens are signed by `signSuperToken()` and intentionally omit `id`.
    // Guard against privilege escalation if a member token is ever mis-issued with role "super".
    if (!payload || payload.id || !payload.email || (payload.role !== "super" && payload.role !== "super_admin")) {
      return res.status(403).json({ error: "Forbidden" });
    }
    req.superAdmin = payload;
    return next();
  } catch (e) {
    return res.status(401).json({ error: "Unauthorized" });
  }
}
