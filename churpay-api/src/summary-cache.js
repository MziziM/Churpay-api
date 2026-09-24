// Per-church cache for slow read-only summaries (dashboard totals, digital growth, attendance, calendar).
// An entry lives SUMMARY_CACHE_MS (default 60 s) and is dropped the moment anyone in that church writes
// through the API, so a change made in the portal shows on the next read; changes that arrive outside
// the API (payment webhooks) show within the window.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const TTL_MS = Math.max(0, Number(process.env.SUMMARY_CACHE_MS || 60000) || 0);
const MAX_ENTRIES = 5000;
const entries = new Map();
const churchVersion = new Map();
// The API runs as several pm2 workers on one box; a write on one worker must invalidate the others'
// entries too. The church's version is the mtime of a marker file every worker can stat (no extra
// database connections, no migration). The in-memory map is the fallback when the directory is unusable.
const VERSION_DIR = process.env.SUMMARY_CACHE_DIR || path.join(os.tmpdir(), "churpay-summary-cache");
function versionPath(churchId) {
  return path.join(VERSION_DIR, String(churchId).replace(/[^a-zA-Z0-9_-]/g, "_"));
}
function currentVersion(churchId) {
  try {
    return fs.statSync(versionPath(churchId)).mtimeMs;
  } catch (_err) {
    return churchVersion.get(String(churchId)) || 0;
  }
}

function churchOf(req) {
  return String((req.user && (req.user.church_id || req.user.churchId)) || "");
}
function stableQuery(query) {
  const q = query && typeof query === "object" ? query : {};
  return Object.keys(q).sort().map((k) => `${k}=${Array.isArray(q[k]) ? q[k].join(",") : String(q[k])}`).join("&");
}

export function bumpChurchCache(churchId) {
  if (!churchId) return;
  const now = Date.now();
  churchVersion.set(String(churchId), now);
  try {
    fs.mkdirSync(VERSION_DIR, { recursive: true });
    const marker = versionPath(churchId);
    fs.writeFileSync(marker, String(now));
    fs.utimesSync(marker, now / 1000, now / 1000);
  } catch (_err) {
    // fall back to the in-memory version for this worker
  }
}

export function summaryCacheStats() {
  return { entries: entries.size, ttlMs: TTL_MS };
}

/** Express middleware: any successful non-GET request under the mount drops that church's cached summaries. */
export function summaryCacheInvalidator() {
  return (req, res, next) => {
    if (req.method === "GET" || req.method === "HEAD" || req.method === "OPTIONS") return next();
    res.on("finish", () => {
      if (res.statusCode < 400) bumpChurchCache(churchOf(req));
    });
    next();
  };
}

/** Express middleware placed after auth: serve a fresh cached JSON body, or capture the handler's res.json(). */
export function summaryCache(keyFn) {
  return async (req, res, next) => {
    if (!TTL_MS) return next();
    const churchId = churchOf(req);
    if (!churchId) return next();
    const role = String((req.user && req.user.role) || "");
    // a person limited to some branches must never be served the whole church's figures, or the other way round
    let branches = "all";
    try {
      // loaded here, not at the top, so modules that use this cache do not need the database to load
      const { branchScopeForRequest } = await import("./church-branches.js");
      const scope = await branchScopeForRequest(req, churchId);
      if (scope) branches = [...scope].sort().join(",");
    } catch (_err) {
      return next();
    }
    const key = `${churchId}|${role}|${branches}|${keyFn ? keyFn(req) : `${req.method} ${req.baseUrl || ""}${req.path}?${stableQuery(req.query)}`}`;
    const version = currentVersion(churchId);
    const hit = entries.get(key);
    if (hit && hit.expiresAt > Date.now() && hit.version === version) {
      res.setHeader("X-Summary-Cache", "hit");
      return res.json(hit.value);
    }
    const original = res.json.bind(res);
    res.setHeader("X-Summary-Cache", "miss");
    res.json = (body) => {
      if (res.statusCode < 300 && body && typeof body === "object") {
        if (entries.size >= MAX_ENTRIES) entries.clear();
        entries.set(key, { value: body, expiresAt: Date.now() + TTL_MS, version });
      }
      return original(body);
    };
    next();
  };
}

/** Wrap a plain (req, res) handler with summaryCache for routers that take handlers, not middleware chains. */
export function cachedHandler(fn, keyFn) {
  const guard = summaryCache(keyFn);
  return (req, res, next) => guard(req, res, () => fn(req, res, next));
}
