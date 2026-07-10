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
