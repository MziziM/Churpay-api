const AUTHENTICATED_IDENTITY_PREFIXES = ["uid:", "church:", "super:"];
const SESSION_PROFILE_READ_PATHS = new Set(["/me", "/church/me"]);

function normalizeMountedPath(value) {
  const raw = String(value || "")
    .split("?", 1)[0]
    .trim();
  if (!raw) return "/";
  const withLeadingSlash = raw.startsWith("/") ? raw : `/${raw}`;
  return withLeadingSlash.length > 1 ? withLeadingSlash.replace(/\/+$/, "") : withLeadingSlash;
}

export function isAuthenticatedRateLimitIdentity(identity) {
  const normalized = String(identity || "");
  return AUTHENTICATED_IDENTITY_PREFIXES.some((prefix) => normalized.startsWith(prefix));
}

export function shouldSkipAuthRateLimit(req, identity) {
  const method = String(req?.method || "GET").toUpperCase();
  if (method !== "GET" && method !== "HEAD") return false;

  const mountedPath = normalizeMountedPath(req?.path || req?.url);
  return SESSION_PROFILE_READ_PATHS.has(mountedPath) && isAuthenticatedRateLimitIdentity(identity);
}

// The account a sign-in, sign-up or reset request is about (email, phone or username), so the brute-force limit can
// follow the account and not only the address. A congregation on one church Wi-Fi, or on a mobile network that shares
// addresses, arrives from a single IP: counting by IP alone locks the whole church out on launch Sunday.
export function authRateLimitSubject(req) {
  const body = req?.body && typeof req.body === "object" ? req.body : {};
  // A two-step or reset request carries no email, so its challenge or token is the subject: guessing a code stays at 30 tries.
  const raw =
    body.identifier ?? body.email ?? body.phone ?? body.username ?? body.adminEmail ?? body.challengeId ?? body.token ?? "";
  if (typeof raw !== "string" && typeof raw !== "number") return "";
  return String(raw).trim().toLowerCase().replace(/\s+/g, "").slice(0, 160);
}
