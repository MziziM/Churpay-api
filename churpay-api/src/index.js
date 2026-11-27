import "dotenv/config";
import express from "express";
import path from "path";
import { readFile, stat as fsStat } from "node:fs/promises";
import { readFileSync as readNotFoundPageFile } from "node:fs";
import cors from "cors";
import compression from "compression";
import jwt from "jsonwebtoken";
import { createHash } from "node:crypto";
import payments from "./routes.payments.js";
import cardMachineRoutes, { sweepHaloGifts } from "./routes.card-machine.js";
import { summaryCacheInvalidator } from "./summary-cache.js";
import webhooks from "./routes.webhooks.js";
import superRoutes from "./routes.super.js";
import { createPasskeysRouter } from "./passkeys.js";
import publicRoutes from "./routes.public.js";
import publicFeedbackRoutes from "./routes.public-feedback.js";
import publicDocumentAskRoutes from "./routes.onboarding-document-asks.js";
import { createChurchLoginEmailPublicRouter } from "./church-logins.js";
import publicProposalRoutes from "./routes.public-proposals.js";
import { createBroadcastPixelRouter } from "./routes.super-broadcasts.js";
import authRoutes from "./routes.auth.js";
import receiptRoutes from "./routes.receipts.js";
import notificationRoutes from "./routes.notifications.js";
import aiRoutes from "./routes.ai.js";
import { runNotificationJobs, runNotificationOutboxJobs } from "./notification-jobs.js";
import { runChurchGrowthJobs } from "./church-growth-jobs.js";
import { runSubscriptionReconcileJobs } from "./subscription-jobs.js";
import { runPaystackFeeCheck } from "./paystack-fee-check.js";
import { runPageCheck } from "./page-check.js";
import { runRetention } from "./retention-job.js";
import { runPurchaseReminders } from "./purchase-reminders.js";
import { runRecurringExpenses } from "./recurring-expenses.js";
import { runCrmMailInbox } from "./crm-mail-inbox.js";
import { runAppStoreStats } from "./app-store-stats.js";
import { runWappointCheck, wappointCheckConfig } from "./wappoint-check.js";
import { runGrowthSubscriptionRetryJobs } from "./growth-subscription-retry-jobs.js";
import { runWebhookInboxJobs } from "./payment-webhook-jobs.js";
import { runWebhookDeadLetterAlertJobs } from "./payment-webhook-alert-jobs.js";
import { runPaymentIntentReconciliationJobs } from "./payment-intent-reconcile-jobs.js";
import { runPaystackRecurringGivingJobs } from "./recurring-giving-jobs.js";
import { runPayoutPoller } from "./jobs/payout-poller.js";
import { runPayoutReconciliation, runSuperPayoutDigestJob } from "./jobs/payout-reconciliation.js";
import { runSalesDailyDigest, runLeadHealthWeekly, runRepReviewWeekly } from "./sales-digest-jobs.js";
import { runPromiseReminders } from "./sales-promises.js";
import { resolveTwilioContentSid, sendWhatsAppContentViaTwilio } from "./messaging-twilio.js";
import { runTeamDayEmail } from "./sales-team-activity.js";
import { runOpsReport, sastParts } from "./ops-reports.js";
import { assertPaymentSchemaReady } from "./payments/payment-drift-guard.js";
import { db } from "./db.js";
import { authRateLimitSubject, shouldSkipAuthRateLimit } from "./auth-rate-limit-policy.js";
import { errorTrackingMiddleware, installErrorTracking } from "./error-tracking.js";
import { periodLockAnswers } from "./finance-close.js";
import { renderPortalHtml, stampPortalAssets } from "./portal-asset-stamp.js";
import { addChurchPage } from "./portal-signup-mirror.js";

process.on("unhandledRejection", (e) => console.error("UNHANDLED REJECTION", e));
process.on("uncaughtException", (e) => console.error("UNCAUGHT EXCEPTION", e));

const app = express();
app.disable("x-powered-by");
const isProduction = process.env.NODE_ENV === "production";
const jsonBodyLimit = String(process.env.JSON_BODY_LIMIT || "35mb");
const jwtSecret = process.env.JWT_SECRET || (isProduction ? null : "churpay-dev-insecure-secret-change-me");
const runtimeRole = String(process.env.RUNTIME_ROLE || process.env.APP_ROLE || "all")
  .trim()
  .toLowerCase();
// Errors are recorded and the owner is told (error-tracking.js); "worker" and "api" are kept apart.
installErrorTracking({ source: /worker|jobs/i.test(runtimeRole) ? "worker" : "api" });
const runApiServer = runtimeRole !== "worker";
const runBackgroundJobs = runtimeRole !== "api";
const keepJobTimersReferenced = runBackgroundJobs && !runApiServer;

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function parseIntEnv(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

const rateLimitTokenCache = new Map();
const rateLimitTokenCacheMax = parseIntEnv("RATE_LIMIT_TOKEN_CACHE_MAX", 5000);
const rateLimitTokenCacheTtlMs = parseIntEnv("RATE_LIMIT_TOKEN_CACHE_TTL_MS", 60 * 1000);
const rateLimitBucketMax = parseIntEnv("RATE_LIMIT_BUCKET_MAX", 50000);
const authRateBucketMax = parseIntEnv("AUTH_RATE_LIMIT_BUCKET_MAX", Math.max(5000, Math.trunc(rateLimitBucketMax / 2)));
const exposeRouteInspector = parseBool(process.env.EXPOSE_ROUTE_INSPECTOR, !isProduction);

function extractBearerToken(authHeader) {
  const raw = String(authHeader || "").trim();
  if (!raw) return "";
  const match = raw.match(/^bearer\s+(.+)$/i);
  if (!match) return "";
  return String(match[1] || "")
    .trim()
    .replace(/\s+/g, "");
}

function fingerprintToken(token) {
  return createHash("sha256").update(token).digest("hex").slice(0, 24);
}

function pruneRateLimitTokenCache(now) {
  for (const [key, value] of rateLimitTokenCache.entries()) {
    if (!value || value.expiresAt <= now) {
      rateLimitTokenCache.delete(key);
    }
  }

  if (rateLimitTokenCache.size <= rateLimitTokenCacheMax) return;
  const overflow = rateLimitTokenCache.size - rateLimitTokenCacheMax;
  let removed = 0;
  for (const key of rateLimitTokenCache.keys()) {
    rateLimitTokenCache.delete(key);
    removed += 1;
    if (removed >= overflow) break;
  }
}

function resolveRateLimitIdentity(req, now) {
  const token = extractBearerToken(req.headers?.authorization);
  if (token && token.length <= 4096 && token.split(".").length === 3 && jwtSecret) {
    const tokenKey = fingerprintToken(token);
    const cached = rateLimitTokenCache.get(tokenKey);
    if (cached && cached.expiresAt > now) return cached.identity;

    try {
      const payload = jwt.verify(token, jwtSecret);
      const userId = String(payload?.id || "").trim();
      const churchId = String(
        payload?.church_id || payload?.churchId || payload?.organization_id || payload?.organizationId || ""
      ).trim();
      const superEmail = String(payload?.role || "").toLowerCase() === "super" ? String(payload?.email || "").trim().toLowerCase() : "";
      const identity = userId
        ? `uid:${userId}`
        : churchId
          ? `church:${churchId}`
          : superEmail
            ? `super:${superEmail}`
            : "";
      if (identity) {
        const jwtExpMs = Number(payload?.exp) > 0 ? Number(payload.exp) * 1000 : now + rateLimitTokenCacheTtlMs;
        const expiresAt = Math.max(now + 1000, Math.min(jwtExpMs, now + rateLimitTokenCacheTtlMs));
        rateLimitTokenCache.set(tokenKey, { identity, expiresAt });
        return identity;
      }
    } catch (_) {
      // Invalid/expired token -> fallback to IP.
    }
  }

  const ip = req.ip || req.socket?.remoteAddress || "unknown";
  return `ip:${ip}`;
}

function scheduleRecurring(run, intervalMs) {
  const timer = setInterval(run, intervalMs);
  if (!keepJobTimersReferenced) timer.unref();
  return timer;
}

function msUntilSastTime(hour, minute = 0) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Africa/Johannesburg",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  })
    .formatToParts(new Date())
    .reduce((acc, part) => {
      if (part.type !== "literal") acc[part.type] = part.value;
      return acc;
    }, {});
  const targetUtc = Date.UTC(
    Number(parts.year),
    Number(parts.month) - 1,
    Number(parts.day),
    Number(hour) - 2,
    Number(minute),
    0,
    0
  );
  let ms = targetUtc - Date.now();
  if (ms <= 0) ms += 24 * 60 * 60 * 1000;
  return ms;
}

function scheduleDailySast(run, hour, minute = 0) {
  const scheduleNext = () => {
    const timer = setTimeout(async () => {
      await run();
      scheduleNext();
    }, msUntilSastTime(hour, minute));
    if (!keepJobTimersReferenced) timer.unref();
  };
  scheduleNext();
}

function rewriteChurchOrganizationPath(pathname) {
  return String(pathname || "")
    .replace(/\/organizations(?=\/|$)/g, "/churches")
    .replace(/\/organization(?=\/|$)/g, "/church");
}

function applyOrganizationPathAliases(req, _res, next) {
  const raw = String(req.url || "");
  if (!raw) return next();
  const queryIndex = raw.indexOf("?");
  const pathOnly = queryIndex >= 0 ? raw.slice(0, queryIndex) : raw;
  const query = queryIndex >= 0 ? raw.slice(queryIndex) : "";
  const rewrittenPath = rewriteChurchOrganizationPath(pathOnly);
  if (rewrittenPath !== pathOnly) {
    req.url = `${rewrittenPath}${query}`;
  }
  return next();
}

const trustProxyEnabled = parseBool(process.env.TRUST_PROXY, isProduction);
if (trustProxyEnabled) {
  app.set("trust proxy", parseIntEnv("TRUST_PROXY_HOPS", 1));
}

function buildAllowedOrigins() {
  const origins = new Set();
  const fromEnv = String(process.env.CORS_ORIGINS || "")
    .split(",")
    .map((v) => v.trim())
    .filter(Boolean);
  for (const origin of fromEnv) origins.add(origin);

  const base = process.env.PUBLIC_BASE_URL;
  if (base) {
    try {
      origins.add(new URL(base).origin);
    } catch (_) {}
  }

  return origins;
}

const allowedOrigins = buildAllowedOrigins();
const superRoutesEnabled = parseBool(process.env.SUPER_ROUTES_ENABLED, true);

if (isProduction) {
  if (!process.env.JWT_SECRET) {
    throw new Error("JWT_SECRET is required in production");
  }
  if (allowedOrigins.size === 0) {
    throw new Error("CORS_ORIGINS/PUBLIC_BASE_URL must include at least one allowed browser origin in production");
  }
  if (superRoutesEnabled) {
    const hasEmail = !!String(process.env.SUPER_ADMIN_EMAIL || "").trim();
    const hasPassword = !!String(process.env.SUPER_ADMIN_PASSWORD || "").trim() || !!String(process.env.SUPER_ADMIN_PASSWORD_HASH || "").trim();
    if (!hasEmail || !hasPassword) {
      throw new Error("SUPER_ADMIN_EMAIL and SUPER_ADMIN_PASSWORD (or SUPER_ADMIN_PASSWORD_HASH) are required in production when SUPER_ROUTES_ENABLED=true");
    }
  }
  if (parseBool(process.env.DEMO_MODE, false)) {
    throw new Error("DEMO_MODE is not allowed in production");
  }
}

const corsOptions = {
  origin(origin, cb) {
    // Non-browser clients (curl/mobile native fetch) have no Origin header.
    if (!origin) return cb(null, true);
    if (!isProduction) return cb(null, true);
    return cb(null, allowedOrigins.has(origin));
  },
  credentials: true,
  methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
  allowedHeaders: ["Content-Type", "Authorization"],
  maxAge: 86400,
};

app.use(cors(corsOptions));
app.use(errorTrackingMiddleware);
app.use(periodLockAnswers); // a change to closed books answers 409 with the reason, not a 500 (src/finance-close.js)
app.options("*", cors(corsOptions));
app.use(
  compression({
    threshold: 1024,
    filter: (req, res) => {
      if (req.headers["x-no-compression"]) return false;
      if (req.path === "/api/super/stream") return false; // live updates are streamed, never held back to compress
      return compression.filter(req, res);
    },
  })
);
app.use((req, res, next) => {
  // Lightweight security-header baseline without external middleware dependency.
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("X-Frame-Options", "SAMEORIGIN");
  res.setHeader("Referrer-Policy", "strict-origin-when-cross-origin");
  res.setHeader("X-DNS-Prefetch-Control", "off");
  res.setHeader("X-Permitted-Cross-Domain-Policies", "none");
  res.setHeader(
    "Content-Security-Policy",
    "default-src 'self'; base-uri 'self'; object-src 'none'; frame-ancestors 'self'; " +
      "script-src 'self' 'unsafe-inline' https://js.paystack.co https://checkout.paystack.com; " +
      "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; " +
      "font-src 'self' data: https://fonts.gstatic.com; img-src 'self' data: blob: https:; media-src 'self' blob:; " +
      "connect-src 'self' https://api.churpay.com https://checkout.paystack.com https://api.paystack.co; " +
      "frame-src 'self' blob: https://checkout.paystack.com; form-action 'self' https://checkout.paystack.com"
  );
  res.setHeader("X-XSS-Protection", "1; mode=block");
  if (isProduction) {
    res.setHeader("Strict-Transport-Security", "max-age=31536000; includeSubDomains");
  }
  next();
});
app.use((req, res, next) => {
  if (req.originalUrl.startsWith("/webhooks/paystack")) return next();
  if (req.originalUrl.startsWith("/webhooks/resend")) return next();
  if (req.originalUrl.startsWith("/webhooks/paycloud")) return next();
  return express.json({ limit: jsonBodyLimit })(req, res, next);
});

// Do not pre-parse PayFast ITN as urlencoded; that route captures raw body for signature.
app.use((req, res, next) => {
  if (req.originalUrl.startsWith("/webhooks/payfast/itn")) return next();
  if (req.originalUrl.startsWith("/webhooks/payfast/subscription")) return next();
  if (req.originalUrl.startsWith("/webhooks/paystack")) return next();
  if (req.originalUrl.startsWith("/webhooks/paycloud")) return next();
  return express.urlencoded({ extended: false })(req, res, next);
});

// Ensure API callers get JSON (not an HTML error page) for common body/parser failures.
// This is important for onboarding (base64 docs) and mobile clients that parse JSON.
app.use((err, req, res, next) => {
  if (!err) return next();

  const wantsJson = req.originalUrl?.startsWith("/api/") || req.originalUrl?.startsWith("/auth") || req.originalUrl?.startsWith("/webhooks");
  if (!wantsJson) return next(err);

  const status = Number(err.status || err.statusCode) || 500;
  const type = String(err.type || "");

  if (status === 413 || type === "entity.too.large") {
    if (req.originalUrl?.startsWith("/api/admin/projects")) {
      return res.status(413).json({
        error: "Project pictures are too large. Upload fewer or smaller pictures, or use public image URLs.",
      });
    }
    return res.status(413).json({
      error: "Request is too large. Please upload smaller documents (or contact support to increase upload limits).",
    });
  }

  // A body that isn't valid JSON (or another 4xx from the body parsers) is the caller's mistake, not ours: answer it
  // without logging an error, so internet scanners posting junk don't raise owner alerts (2026-11-04).
  if (type === "entity.parse.failed") return res.status(400).json({ error: "The request body isn't valid JSON." });
  if (status >= 400 && status < 500) return res.status(status).json({ error: "Request failed" });

  // Preserve existing error handling for other errors; return a safe message.
  console.error("[api] middleware error:", err?.message || err);
  return res.status(status >= 400 && status < 600 ? status : 500).json({ error: "Request failed" });
});

function createRateLimiter({ windowMs, max, keyPrefix = "", skip, keyBuilder, maxForIdentity, maxBuckets = rateLimitBucketMax }) {
  const buckets = new Map();
  let gcCounter = 0;

  return (req, res, next) => {
    if (typeof skip === "function" && skip(req)) return next();

    const now = Date.now();
    const identity = typeof keyBuilder === "function" ? keyBuilder(req, now) : req.ip || req.socket?.remoteAddress || "unknown";
    let effectiveMax = max;
    if (typeof maxForIdentity === "function") {
      const nextMax = Number(maxForIdentity({ req, identity, max }));
      if (Number.isFinite(nextMax) && nextMax > 0) {
        effectiveMax = Math.trunc(nextMax);
      }
    }
    const key = `${keyPrefix}${String(identity || "unknown")}`;
    let bucket = buckets.get(key);

    if (!bucket || bucket.resetAt <= now) {
      bucket = { count: 0, resetAt: now + windowMs };
    }

    bucket.count += 1;
    buckets.set(key, bucket);

    gcCounter += 1;
    if (gcCounter % 200 === 0) {
      for (const [bucketKey, value] of buckets.entries()) {
        if (value.resetAt <= now) buckets.delete(bucketKey);
      }
      pruneRateLimitTokenCache(now);
    }

    if (buckets.size > maxBuckets) {
      for (const [bucketKey, value] of buckets.entries()) {
        if (!value || value.resetAt <= now) buckets.delete(bucketKey);
      }
      if (buckets.size > maxBuckets) {
        const overflow = buckets.size - maxBuckets;
        let removed = 0;
        for (const bucketKey of buckets.keys()) {
          buckets.delete(bucketKey);
          removed += 1;
          if (removed >= overflow) break;
        }
      }
    }

    const remaining = Math.max(effectiveMax - bucket.count, 0);
    res.setHeader("X-RateLimit-Limit", String(effectiveMax));
    res.setHeader("X-RateLimit-Remaining", String(remaining));
    res.setHeader("X-RateLimit-Reset", String(Math.ceil(bucket.resetAt / 1000)));

    if (bucket.count > effectiveMax) {
      const retryAfter = Math.max(1, Math.ceil((bucket.resetAt - now) / 1000));
      res.setHeader("Retry-After", String(retryAfter));
      return res.status(429).json({ error: "Too many requests" });
    }

    return next();
  };
}

const globalRateWindowMs = parseIntEnv("RATE_LIMIT_WINDOW_MS", 15 * 60 * 1000);
const globalRateMax = parseIntEnv("RATE_LIMIT_MAX", 300);
const globalRateAuthMultiplier = parseIntEnv("RATE_LIMIT_AUTH_MULTIPLIER", 8);
// Visitors without a token are counted by address. One address can be a whole congregation (church Wi-Fi, or a mobile
// network sharing addresses), so this ceiling is sized for a big church giving from the QR page at offering time.
const globalRateIpMax = parseIntEnv("RATE_LIMIT_IP_MAX", 6000);
const globalRateChurchMultiplier = parseIntEnv("RATE_LIMIT_CHURCH_MULTIPLIER", 2);
const authRateWindowMs = parseIntEnv("AUTH_RATE_LIMIT_WINDOW_MS", 15 * 60 * 1000);
const authRateMax = parseIntEnv("AUTH_RATE_LIMIT_MAX", 30);
const authRateIpMax = parseIntEnv("AUTH_RATE_LIMIT_IP_MAX", 1500);

app.use(
  createRateLimiter({
    windowMs: globalRateWindowMs,
    max: globalRateMax,
    keyBuilder: resolveRateLimitIdentity,
    maxForIdentity: ({ identity, max }) => {
      const tokenIdentity = String(identity || "");
      if (tokenIdentity.startsWith("uid:") || tokenIdentity.startsWith("super:")) {
        return max * globalRateAuthMultiplier;
      }
      if (tokenIdentity.startsWith("church:")) {
        return max * globalRateChurchMultiplier;
      }
      return Math.max(max, globalRateIpMax);
    },
    skip: (req) => req.path === "/health" || req.path === "/api/health",
  })
);

// Compatibility layer while we migrate church* -> organization* paths.
app.use(["/api", "/auth"], applyOrganizationPathAliases);

// Two limits on the sign-in routes. Per account (from one address): 30 tries in 15 minutes, which is what stops password
// guessing. Per address across all accounts: a high ceiling, so a congregation signing in together is not locked out
// while one address hammering thousands of accounts still is.
const authAccountRateLimiter = createRateLimiter({
  windowMs: authRateWindowMs,
  max: authRateMax,
  keyPrefix: "auth:",
  maxBuckets: authRateBucketMax,
  keyBuilder: (req, now) => `${resolveRateLimitIdentity(req, now)}|${authRateLimitSubject(req)}`,
  skip: (req) => !authRateLimitSubject(req) || shouldSkipAuthRateLimit(req, resolveRateLimitIdentity(req, Date.now())),
});
const authAddressRateLimiter = createRateLimiter({
  windowMs: authRateWindowMs,
  max: authRateIpMax,
  keyPrefix: "auth-ip:",
  maxBuckets: authRateBucketMax,
  skip: (req) => shouldSkipAuthRateLimit(req, resolveRateLimitIdentity(req, Date.now())),
});
const authRateLimiter = [authAddressRateLimiter, authAccountRateLimiter];

app.use("/api/auth", authRateLimiter);
app.use("/auth", authRateLimiter);
app.use("/api/super/login", authRateLimiter);

app.get("/health", (_, res) => res.json({ ok: true }));
app.get("/api/health", (_, res) => res.json({ ok: true }));

app.get("/payfast/return", (req, res) => {
  res.status(410).send("PayFast has been retired. Please restart checkout and pay with Paystack.");
});

app.get("/payfast/cancel", (req, res) => {
  res.status(410).send("PayFast has been retired. Please restart checkout and pay with Paystack.");
});

app.get("/paystack/return", (req, res) => {
  const query = req.url.includes("?") ? req.url.slice(req.url.indexOf("?")) : "";
  res.redirect(302, `/api/paystack/return${query}`);
});

app.get("/paystack/cancel", (req, res) => {
  const query = req.url.includes("?") ? req.url.slice(req.url.indexOf("?")) : "";
  res.redirect(302, `/api/paystack/cancel${query}`);
});

// Build marker + route sanity check
const BUILD_MARKER = process.env.BUILD_MARKER || "dev";

app.get(["/build", "/api/build"], (_, res) => {
  res.json({ ok: true, build: BUILD_MARKER });
});

if (exposeRouteInspector) {
  app.get(["/routes", "/api/routes"], (_, res) => {
    const routes = [];
    const stack = app?._router?.stack || [];
    for (const layer of stack) {
      if (layer?.route?.path) {
        const methods = Object.keys(layer.route.methods || {}).filter(Boolean);
        routes.push({ path: layer.route.path, methods });
      }
    }
    res.json({ ok: true, build: BUILD_MARKER, routes });
  });
}

// App Links / Universal Links metadata (must not redirect).
// NOTE: express.static ignores dotfiles by default, so serve `.well-known/*` explicitly.
const WELL_KNOWN_DIR = path.join(process.cwd(), "public", ".well-known");
const PUBLIC_DIR = path.join(process.cwd(), "public");
const GIVE_PAGE_PATH = path.join(PUBLIC_DIR, "give.html");
const ORDER_PAGE_PATH = path.join(PUBLIC_DIR, "order.html");
const EVENT_REGISTER_PAGE_PATH = path.join(PUBLIC_DIR, "event-register.html");
const FORMS_PAGE_PATH = path.join(PUBLIC_DIR, "forms.html");
// the picture a shared link shows when the page has none of its own: the new look (founder 2026-11-25: "can the link
// show new ui/ux" → "all links"; his yes 2026-11-26)
const DEFAULT_SHARE_IMAGE_PATH = "/assets/brand/churpay-share-1200x630.png?v=20261126";
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const JOB_EMPLOYMENT_TYPE_LABELS = {
  FULL_TIME: "Full-time",
  PART_TIME: "Part-time",
  CONTRACT: "Contract",
  INTERNSHIP: "Internship",
  VOLUNTEER: "Volunteer",
};

function normalizeMetaText(value) {
  return String(value == null ? "" : value).replace(/\s+/g, " ").trim();
}

function truncateMetaText(value, maxLength = 220) {
  const text = normalizeMetaText(value);
  if (text.length <= maxLength) return text;
  return `${text.slice(0, Math.max(0, maxLength - 3)).trim()}...`;
}

function formatMetaDate(value) {
  if (!value) return "";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "";
  return date.toLocaleString("en-ZA", {
    day: "2-digit",
    month: "short",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function formatMetaMoney(value) {
  const amount = Number(value || 0);
  if (!Number.isFinite(amount) || amount <= 0) return "";
  return `R${amount.toFixed(2)}`;
}

function formatJobEmploymentType(value) {
  const key = normalizeMetaText(value).toUpperCase();
  return JOB_EMPLOYMENT_TYPE_LABELS[key] || key.replaceAll("_", " ");
}

function escapeHtml(value) {
  return String(value == null ? "" : value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function escapeRegExp(value) {
  return String(value || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function normalizePublicWebBaseUrl() {
  const base = String(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL || "https://churpay.com").trim();
  return base.replace(/\/+$/, "");
}

function normalizePublicApiBaseUrl() {
  const explicit = String(process.env.PUBLIC_API_BASE_URL || process.env.API_BASE_URL || "").trim();
  const publicBase = String(process.env.PUBLIC_BASE_URL || "").trim();
  const fallback = /\/\/api\./i.test(publicBase) ? publicBase : "https://api.churpay.com";
  const base = explicit || fallback;
  return base.replace(/\/+$/, "");
}

function absolutePublicUrl(pathOrUrl, baseUrl = normalizePublicApiBaseUrl()) {
  const raw = String(pathOrUrl || "").trim();
  if (!raw) return "";
  if (/^https?:\/\//i.test(raw)) return raw;
  if (/^\/\//.test(raw)) return `https:${raw}`;
  if (raw.startsWith("/")) return `${baseUrl}${raw}`;
  return `${baseUrl}/${raw.replace(/^\/+/, "")}`;
}

function buildPublicRequestUrl(req) {
  const base = normalizePublicWebBaseUrl();
  const pathWithQuery = String(req.originalUrl || req.url || "/give");
  return `${base}${pathWithQuery.startsWith("/") ? pathWithQuery : `/${pathWithQuery}`}`;
}

function isPublicImageUrl(value) {
  return /^https?:\/\//i.test(String(value || "").trim()) || String(value || "").trim().startsWith("/");
}

function isDataImageUrl(value) {
  return /^data:image\/(?:png|jpe?g|webp);base64,/i.test(String(value || "").trim());
}

function coerceImageUrls(value) {
  if (Array.isArray(value)) return value;
  if (!value) return [];
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed) ? parsed : [];
    } catch (_err) {
      return [];
    }
  }
  return [];
}

function resolveGiveMetaImage(project) {
  if (project?.coverImageIsData && project?.id) {
    return absolutePublicUrl(`/api/public/projects/${encodeURIComponent(project.id)}/cover-image`);
  }

  const candidates = [project?.coverImageUrl, ...coerceImageUrls(project?.imageUrls)];
  for (const candidate of candidates) {
    const url = String(candidate || "").trim();
    if (!url) continue;
    if (isPublicImageUrl(url)) return absolutePublicUrl(url);
    if (isDataImageUrl(url) && project?.id) {
      return absolutePublicUrl(`/api/public/projects/${encodeURIComponent(project.id)}/cover-image`);
    }
  }
  return absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH);
}

function resolveEventMetaImage(event) {
  if (event?.posterDataIsData && event?.id) {
    return absolutePublicUrl(`/api/public/church-life/events/${encodeURIComponent(event.id)}/poster-image`);
  }

  const candidates = [event?.posterUrl, event?.posterDataUrl];
  for (const candidate of candidates) {
    const url = String(candidate || "").trim();
    if (!url) continue;
    if (isPublicImageUrl(url)) return absolutePublicUrl(url);
    if (isDataImageUrl(url) && event?.id) {
      return absolutePublicUrl(`/api/public/church-life/events/${encodeURIComponent(event.id)}/poster-image`);
    }
  }
  return absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH);
}

function buildGiveMetaTags(meta) {
  const title = truncateMetaText(meta?.title || "Give with Churpay", 110);
  const description = truncateMetaText(meta?.description || "Secure church giving powered by Churpay", 220);
  const url = meta?.url || normalizePublicWebBaseUrl();
  const image = meta?.image || absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH);
  const imageAlt = truncateMetaText(meta?.imageAlt || title, 120);

  return [
    `<title>${escapeHtml(title)}</title>`,
    `<meta name="description" content="${escapeHtml(description)}" />`,
    `<meta property="og:title" content="${escapeHtml(title)}" />`,
    `<meta property="og:description" content="${escapeHtml(description)}" />`,
    `<meta property="og:type" content="website" />`,
    `<meta property="og:url" content="${escapeHtml(url)}" />`,
    `<meta property="og:image" content="${escapeHtml(image)}" />`,
    `<meta property="og:image:secure_url" content="${escapeHtml(image)}" />`,
    `<meta property="og:image:alt" content="${escapeHtml(imageAlt)}" />`,
    `<meta name="twitter:card" content="summary_large_image" />`,
    `<meta name="twitter:title" content="${escapeHtml(title)}" />`,
    `<meta name="twitter:description" content="${escapeHtml(description)}" />`,
    `<meta name="twitter:image" content="${escapeHtml(image)}" />`,
    ...(meta?.canonical ? [`<link rel="canonical" href="${escapeHtml(meta.canonical)}" />`] : []),
  ].join("\n  ");
}

function injectGivePageMeta(html, meta) {
  let nextHtml = String(html || "");
  nextHtml = nextHtml.replace(/\s*<title>[\s\S]*?<\/title>/i, "");

  const metaNames = ["description", "twitter:card", "twitter:title", "twitter:description", "twitter:image"];
  const metaProperties = [
    "og:title",
    "og:description",
    "og:type",
    "og:url",
    "og:image",
    "og:image:secure_url",
    "og:image:alt",
  ];

  for (const name of metaNames) {
    nextHtml = nextHtml.replace(
      new RegExp(`\\s*<meta\\s+[^>]*name=["']${escapeRegExp(name)}["'][^>]*>`, "gi"),
      ""
    );
  }
  for (const property of metaProperties) {
    nextHtml = nextHtml.replace(
      new RegExp(`\\s*<meta\\s+[^>]*property=["']${escapeRegExp(property)}["'][^>]*>`, "gi"),
      ""
    );
  }

  if (meta?.canonical) nextHtml = nextHtml.replace(/\s*<link\s+[^>]*rel=["']canonical["'][^>]*>/gi, "");
  return nextHtml.replace(/<\/head>/i, `\n  ${buildGiveMetaTags(meta)}\n</head>`);
}

async function loadGivePageHtml() {
  return readFile(GIVE_PAGE_PATH, "utf8");
}

async function loadEventRegisterPageHtml() {
  return readFile(EVENT_REGISTER_PAGE_PATH, "utf8");
}

async function loadGivePageMeta(req) {
  const joinCode = normalizeMetaText(req.params?.joinCode).toUpperCase();
  const fundCode = normalizeMetaText(req.query?.fund).toLowerCase();
  const projectKey = normalizeMetaText(req.query?.project).toLowerCase();
  const url = buildPublicRequestUrl(req);
  const defaultMeta = {
    title: "Give with Churpay",
    description: "Secure church giving powered by Churpay",
    image: absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH),
    imageAlt: "Churpay",
    url,
  };

  if (!joinCode || ["launch", "app", "home"].includes(joinCode.toLowerCase())) return defaultMeta;

  const church = await db.oneOrNone(
    `
    select id, name, join_code as "joinCode"
    from churches
    where upper(join_code)=upper($1)
      and coalesce(active, true) = true
    limit 1
    `,
    [joinCode]
  );
  if (!church) return defaultMeta;

  if (projectKey) {
    const project = await db.oneOrNone(
      `
      select
        cp.id,
        cp.title,
        cp.slug,
        cp.summary,
        cp.story,
        case
          when cp.cover_image_url ilike 'data:image/%;base64,%' then ''
          else cp.cover_image_url
        end as "coverImageUrl",
        (cp.cover_image_url ilike 'data:image/%;base64,%') as "coverImageIsData",
        coalesce(cp.target_amount, 0)::numeric as "targetAmount",
        c.name as "churchName",
        f.name as "fundName",
        f.code as "fundCode"
      from church_projects cp
      join churches c
        on c.id = cp.church_id
       and coalesce(c.active, true) = true
      left join funds f
        on f.id = cp.fund_id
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

    if (project) {
      const title = `${project.title || "Church project"} | ${project.churchName || church.name}`;
      const description =
        project.summary ||
        project.story ||
        `Support ${project.title || "this church project"} with ${project.churchName || church.name}.`;
      return {
        title,
        description,
        image: resolveGiveMetaImage(project),
        imageAlt: `${project.title || "Church project"} project photo`,
        url,
      };
    }
  }

  let fund = null;
  if (fundCode) {
    fund = await db.oneOrNone(
      `
      select name, code
      from funds
      where church_id=$1
        and lower(code)=lower($2)
        and coalesce(active, true)=true
      limit 1
      `,
      [church.id, fundCode]
    );
  }

  return {
    ...defaultMeta,
    title: `Give to ${church.name} | Churpay`,
    description: fund?.name
      ? `Support ${fund.name} at ${church.name} through secure giving powered by Churpay.`
      : `Support ${church.name} through secure giving powered by Churpay.`,
    imageAlt: church.name,
  };
}

async function loadEventRegistrationMeta(req) {
  const eventId = normalizeMetaText(req.query?.eventId || req.params?.eventId);
  const url = buildPublicRequestUrl(req);
  const defaultMeta = {
    title: "Church event registration | Churpay",
    description: "Register for a church event securely through Churpay.",
    image: absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH),
    imageAlt: "Churpay",
    url,
  };

  if (!UUID_RE.test(eventId)) return defaultMeta;

  const event = await db.oneOrNone(
    `
    select
      e.id,
      e.title,
      e.description,
      e.starts_at as "startsAt",
      e.ends_at as "endsAt",
      e.venue,
      case
        when e.poster_url ilike 'data:image/%;base64,%' then ''
        else e.poster_url
      end as "posterUrl",
      case
        when e.poster_data_url ilike 'data:image/%;base64,%' then ''
        else e.poster_data_url
      end as "posterDataUrl",
      (e.poster_url ilike 'data:image/%;base64,%' or e.poster_data_url ilike 'data:image/%;base64,%') as "posterDataIsData",
      e.is_ticketed as "isTicketed",
      e.price,
      c.name as "churchName"
    from church_events e
    join churches c
      on c.id = e.church_id
     and coalesce(c.active, true) = true
    where e.id = $1
      and e.status = 'PUBLISHED'
      and coalesce(e.ends_at, e.starts_at) >= now() - interval '1 day'
    limit 1
    `,
    [eventId]
  );
  if (!event) return defaultMeta;

  const date = formatMetaDate(event.startsAt);
  const venue = normalizeMetaText(event.venue);
  const price = event.isTicketed ? formatMetaMoney(event.price) : "Free registration";
  const details = [date, venue, price].filter(Boolean).join(" - ");
  const fallbackDescription = `${event.churchName || "A Churpay church"} invites you to ${event.title || "this church event"}${details ? `: ${details}.` : "."}`;

  return {
    title: `${event.title || "Church event"} | ${event.churchName || "Churpay"}`,
    description: event.description || fallbackDescription,
    image: resolveEventMetaImage(event),
    imageAlt: `${event.title || "Church event"} poster`,
    url,
  };
}

async function loadJobShareMeta(req) {
  const slug = normalizeMetaText(req.params?.slug).toLowerCase();
  const url = buildPublicRequestUrl(req);
  const defaultMeta = {
    title: "Church jobs | Churpay",
    description: "Browse church jobs posted by verified churches using Churpay.",
    image: absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH),
    imageAlt: "Churpay church jobs",
    url,
  };

  if (!slug) return defaultMeta;

  const job = await db.oneOrNone(
    `
    select
      j.id,
      j.title,
      j.slug,
      j.employment_type as "employmentType",
      j.location,
      j.department,
      j.summary,
      j.description,
      c.name as "churchName"
    from job_adverts j
    left join churches c
      on c.id = j.church_id
    where lower(j.slug) = lower($1)
      and j.status = 'PUBLISHED'
      and (j.published_at is null or j.published_at <= now())
      and (j.expires_at is null or j.expires_at > now())
    limit 1
    `,
    [slug]
  );
  if (!job) return defaultMeta;

  const details = [
    job.churchName,
    job.location,
    job.department,
    formatJobEmploymentType(job.employmentType),
  ].filter(Boolean).join(" - ");

  return {
    title: `${job.title || "Church role"} | ${job.churchName || "Churpay"}`,
    description: job.summary || job.description || `View this church role${details ? `: ${details}` : ""}.`,
    image: absolutePublicUrl(DEFAULT_SHARE_IMAGE_PATH),
    imageAlt: "Churpay church jobs",
    url,
    targetUrl: `${normalizePublicWebBaseUrl()}/jobs/${encodeURIComponent(job.slug || slug)}`,
  };
}

async function sendGivePage(req, res) {
  try {
    const [html, meta] = await Promise.all([loadGivePageHtml(), loadGivePageMeta(req)]);
    // A church's page is indexed once, at its api host: ?fund= variants fold into it, a project stays its own page.
    const joinCode = normalizeMetaText(req.params?.joinCode).toUpperCase();
    if (joinCode && meta.title !== "Give with Churpay") {
      const projectKey = normalizeMetaText(req.query?.project).toLowerCase();
      meta.canonical = `${normalizePublicApiBaseUrl()}/g/${encodeURIComponent(joinCode)}${projectKey ? `?project=${encodeURIComponent(projectKey)}` : ""}`;
    }
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Cache-Control", "public, max-age=60");
    return res.status(200).send(injectGivePageMeta(html, meta));
  } catch (err) {
    console.error("[give-page] metadata render failed", err?.message || err);
    return res.sendFile(GIVE_PAGE_PATH);
  }
}

async function sendEventRegistrationPage(req, res) {
  try {
    const [html, meta] = await Promise.all([loadEventRegisterPageHtml(), loadEventRegistrationMeta(req)]);
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Cache-Control", "public, max-age=60");
    return res.status(200).send(injectGivePageMeta(html, meta));
  } catch (err) {
    console.error("[event-register-page] metadata render failed", err?.message || err);
    return res.sendFile(EVENT_REGISTER_PAGE_PATH);
  }
}

function sendFormsPage(_req, res) {
  res.setHeader("Cache-Control", "no-store");
  return res.sendFile(FORMS_PAGE_PATH, (err) => {
    if (!err || res.headersSent) return;
    return res.status(err.statusCode || 404).send("Churpay Forms page is unavailable.");
  });
}

async function sendJobSharePage(req, res) {
  try {
    const meta = await loadJobShareMeta(req);
    const targetUrl = meta.targetUrl || `${normalizePublicWebBaseUrl()}/jobs`;
    const html = `<!doctype html>
<html lang="en-ZA">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    ${buildGiveMetaTags(meta)}
    <link rel="canonical" href="${escapeHtml(targetUrl)}" />
    <meta http-equiv="refresh" content="0;url=${escapeHtml(targetUrl)}" />
  </head>
  <body>
    <p><a href="${escapeHtml(targetUrl)}">Open this Churpay job</a></p>
    <script>window.location.replace(${JSON.stringify(targetUrl)});</script>
  </body>
</html>`;
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Cache-Control", "public, max-age=60");
    return res.status(200).send(html);
  } catch (err) {
    console.error("[job-share-page] metadata render failed", err?.message || err);
    return res.redirect(302, `${normalizePublicWebBaseUrl()}/jobs`);
  }
}

function parseDataImage(value) {
  const match = String(value || "").trim().match(/^data:(image\/(?:png|jpe?g|webp));base64,([\s\S]+)$/i);
  if (!match) return null;
  const mimeType = match[1].toLowerCase() === "image/jpg" ? "image/jpeg" : match[1].toLowerCase();
  const base64 = match[2].replace(/\s+/g, "");
  if (!base64 || base64.length > 12 * 1024 * 1024) return null;
  return { mimeType, buffer: Buffer.from(base64, "base64") };
}

app.get("/.well-known/assetlinks.json", (_req, res) => {
  res.type("application/json");
  res.sendFile(path.join(WELL_KNOWN_DIR, "assetlinks.json"), (err) => {
    if (err) res.status(err?.statusCode || 404).end();
  });
});

app.get(["/.well-known/apple-app-site-association", "/apple-app-site-association"], (_req, res) => {
  res.type("application/json");
  res.sendFile(path.join(WELL_KNOWN_DIR, "apple-app-site-association"), (err) => {
    if (err) res.status(err?.statusCode || 404).end();
  });
});

// Backward-compatible alias for previously shared event registration links.
app.get(["/event-register.html", "/public/event-register.html"], (req, res) => {
  sendEventRegistrationPage(req, res);
});

// Backward-compatible alias for event ticket proof links.
app.get("/public/event-ticket.html", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "event-ticket.html"));
});

// Short ticket links used by SMS/WhatsApp delivery. They redirect to the
// signed, full-length web ticket URL without exposing the long token in SMS.
app.get(["/t/:ticketCode", "/api/t/:ticketCode"], async (req, res) => {
  try {
    const ticketCode = String(req.params?.ticketCode || "").trim().toUpperCase();
    if (!/^EVT-[A-F0-9]{4}-[A-F0-9]{4}-[A-F0-9]{4}$/.test(ticketCode)) {
      return res.status(404).send("Ticket not found");
    }
    const row = await db.oneOrNone(
      `
      select ticket_token as "ticketToken"
      from church_event_ticket_links
      where ticket_code = $1
      limit 1
      `,
      [ticketCode]
    );
    if (!row?.ticketToken) return res.status(404).send("Ticket not found");
    return res.redirect(302, `/event-ticket.html?ticket=${encodeURIComponent(row.ticketToken)}`);
  } catch (err) {
    console.error("[event-ticket-short-link] redirect failed", err?.message || err);
    return res.status(500).send("Ticket link unavailable");
  }
});

// Backward-compatible alias for service stream check-in links.
app.get("/public/stream-checkin.html", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "stream-checkin.html"));
});

// Sunday/member QR check-in links. The HTML performs the native app handoff.
app.get(
  [
    "/check-in",
    "/checkin",
    "/check-in.html",
    "/public/check-in.html",
    "/church-life/check-in",
    "/church-life/check-in.html",
    "/public/church-life/check-in",
    "/public/church-life/check-in.html",
  ],
  (_req, res) => {
    res.set("Cache-Control", "no-store");
    res.sendFile(path.join(process.cwd(), "public", "check-in.html"));
  }
);

// Beta portal shell: the app script lives in admin/beta-app.js and is cached for a year; the page carries the
// script's content hash so every deploy busts the cache without a manual version bump. The page itself stays no-store.
const BETA_SHELL_PATH = path.join(PUBLIC_DIR, "admin", "beta.html");
const BETA_APP_PATH = path.join(PUBLIC_DIR, "admin", "beta-app.js");
let betaShellCache = null;
async function betaShellHtml() {
  const [shellStat, appStat] = await Promise.all([fsStat(BETA_SHELL_PATH), fsStat(BETA_APP_PATH)]);
  const key = `${shellStat.mtimeMs}:${shellStat.size}:${appStat.mtimeMs}:${appStat.size}`;
  if (!betaShellCache || betaShellCache.key !== key) {
    const [shell, app] = await Promise.all([readFile(BETA_SHELL_PATH, "utf8"), readFile(BETA_APP_PATH)]);
    const version = createHash("sha1").update(app).digest("hex").slice(0, 12);
    betaShellCache = { key, shell: shell.replace(/__BETA_APP_V__/g, version) };
  }
  // stamped on every request: the page's other assets (beta-sunset.js, the CSS) change without beta.html changing
  return stampPortalAssets(betaShellCache.shell, PUBLIC_DIR);
}
// Clean portal addresses (founder 2026-10-14: 'yes rename them'). The old beta.html addresses keep working as
// permanent redirects so bookmarks, home-screen apps and links in old emails still land in the right place.
const PORTAL_PAGES = {
  "/super/portal": "super/beta.html",
  "/super/support": "super/support-beta.html",
  "/super/sales": "super/sales-beta.html",
  "/super/team": "super/team-beta.html",
};
const OLD_PORTAL_ADDRESSES = {
  "/admin/beta.html": "/admin/portal",
  "/super/beta.html": "/super/portal",
  "/super/support-beta.html": "/super/support",
  "/super/sales-beta.html": "/super/sales",
  "/super/team-beta.html": "/super/team",
  "/support/beta.html": "/super/support",
};
app.get(Object.keys(OLD_PORTAL_ADDRESSES), (req, res) => {
  const query = req.originalUrl.indexOf("?");
  const to = OLD_PORTAL_ADDRESSES[req.path] || OLD_PORTAL_ADDRESSES[req.path.replace(/\/+$/, "")];
  res.redirect(301, to + (query >= 0 ? req.originalUrl.slice(query) : ""));
});
app.get(Object.keys(PORTAL_PAGES), async (req, res, next) => {
  try {
    // "/super/sales/" (a trailing slash) matches the same route; look the page up without it, or it was a 500
    const page = PORTAL_PAGES[req.path] || PORTAL_PAGES[req.path.replace(/\/+$/, "")];
    if (!page) return next();
    const html = await renderPortalHtml(path.join(PUBLIC_DIR, page), PUBLIC_DIR);
    res.setHeader("Cache-Control", "no-store");
    res.type("html").send(html);
  } catch (err) {
    next(err);
  }
});
app.get("/admin/portal", async (req, res, next) => {
  try {
    const html = await betaShellHtml();
    res.setHeader("Cache-Control", "no-store");
    res.type("html").send(html);
  } catch (err) {
    next(err);
  }
});

// Classic is closed (founder 2026-10-14: 'i think now we need to close classics'). The owner, support and sales
// Classic pages send people to the sign-in page, which forwards each signed-in person to their workspace. The
// admin Classic page stays only as the church sign-in page and hands every signed-in admin to the portal (app.js).
const SUPER_CLASSIC_PAGE = /^\/super(?:\/(?:index\.html|dashboard|overview|analytics|revenue(?:\/analytics|\/funds)?|churches(?:\/[^/]+)?|church-portfolio(?:\/[^/]+)?|organizations(?:\/[^/]+)?|projects|onboarding|activation|bookings|growth-ops(?:\/jobs)?|jobs|transactions|funds|members|settings|audit-logs|platform-control(?:\/members)?|compliance)?)?\/?$/;
app.get(SUPER_CLASSIC_PAGE, (req, res) => {
  res.redirect(302, "/super/login/");
});

// Owner portal › Churches › Add a church: churpay.com/onboarding as the website has it (src/portal-signup-mirror.js)
app.get("/super/add-church.html", async (_req, res, next) => {
  try {
    const html = await addChurchPage(PUBLIC_DIR);
    res.setHeader("Cache-Control", "no-store");
    return res.type("html").send(html);
  } catch (err) {
    return next(err);
  }
});

// Portal pages (/admin/*.html, /super/**/*.html and their directory index pages) are sent with every local
// script and stylesheet stamped by content hash, because those assets are cached immutable for a year below.
app.use(async (req, res, next) => {
  if (req.method !== "GET" && req.method !== "HEAD") return next();
  let pathname;
  try {
    pathname = decodeURIComponent(req.path || "");
  } catch {
    return next();
  }
  if (!/^\/(?:admin|super)\//.test(pathname)) return next();
  const rel = pathname.endsWith("/") ? `${pathname}index.html` : pathname;
  if (!rel.endsWith(".html")) return next();
  const absPath = path.join(PUBLIC_DIR, rel);
  if (!path.resolve(absPath).startsWith(path.resolve(PUBLIC_DIR) + path.sep)) return next();
  try {
    const html = await renderPortalHtml(absPath, PUBLIC_DIR);
    res.setHeader("Cache-Control", "no-store");
    return res.type("html").send(html);
  } catch (err) {
    if (err?.code === "ENOENT" || err?.code === "EISDIR") return next();
    return next(err);
  }
});

// Serve static files from public directory.
// Admin/super portals are no-store to prevent stale UI bundles in webviews.
app.use(
  express.static(PUBLIC_DIR, {
    setHeaders: (res, filePath) => {
      const relPath = path.relative(PUBLIC_DIR, filePath).replace(/\\/g, "/");
      const isPortalAsset = relPath.startsWith("admin/") || relPath.startsWith("super/");
      if (!isPortalAsset) {
        // /brand and /assets scripts and stylesheets asked for with a content stamp (?v=, set by portal-asset-stamp.js)
        // are kept a year; the same file asked for without one (the website, emails) keeps the usual short check
        const stamped = /^(?:brand|assets)\//.test(relPath) && /\.(?:js|css)$/i.test(relPath) && res.req && res.req.query && res.req.query.v;
        if (stamped) res.setHeader("Cache-Control", "public, max-age=31536000, immutable");
        // the fonts and brand pictures the portals draw with change rarely: kept a day instead of asked again each visit
        else if (/^assets\/(?:fonts|brand)\//.test(relPath)) res.setHeader("Cache-Control", "public, max-age=86400");
        return;
      }

      const isHtml = relPath.endsWith(".html");
      // dashboard.css used to be here too; its ?v= is a content stamp now, so it is kept like every portal stylesheet
      const isAdminRuntimeAsset =
        relPath === "admin/sw.js" ||
        relPath === "super/sales-sw.js";
      if (isHtml || isAdminRuntimeAsset) {
        // Keep HTML, service workers, and fast-moving beta runtime CSS non-cacheable.
        res.setHeader("Cache-Control", "no-store");
        return;
      }

      // Cache-bust query params are appended to portal assets; allow long-lived caching.
      const isStaticAsset = /\.(?:js|css|map|svg|png|jpg|jpeg|gif|webp|ico|woff|woff2|ttf|eot)$/i.test(relPath);
      if (isStaticAsset) {
        res.setHeader("Cache-Control", "public, max-age=31536000, immutable");
        return;
      }

      res.setHeader("Cache-Control", "public, max-age=3600");
    },
  })
);

// Convenience redirect for admin portal root.
app.get("/admin", (_req, res) => {
  res.redirect(302, "/admin/home");
});

app.get("/admin/", (_req, res) => {
  res.redirect(302, "/admin/home");
});

function sendPortalShell(res, portal) {
  res.setHeader("Cache-Control", "no-store");
  return renderPortalHtml(path.join(PUBLIC_DIR, portal, "index.html"), PUBLIC_DIR)
    .then((html) => res.type("html").send(html))
    .catch((err) => res.status(err?.code === "ENOENT" ? 404 : 500).end());
}

app.get(
  [
    "/admin/home",
    "/admin/finance",
    "/admin/finance/giving-analytics",
    "/admin/finance/statements",
    "/admin/finance/funds",
    "/admin/projects",
    "/admin/forms",
    "/admin/finance/qr",
    "/admin/finance/reliability",
    "/admin/people",
    "/admin/church-life",
    "/admin/comms",
    "/admin/setup",
  ],
  (_req, res) => {
    sendPortalShell(res, "admin");
  }
);

app.get(/^\/admin(?:\/.*)?$/, (req, res, next) => {
  if (path.extname(req.path)) return next();
  return sendPortalShell(res, "admin");
});

// The support workspace lives under the owner portal; /support is the address people are told.
app.get(["/support", "/support/"], (_req, res) => {
  res.redirect(302, "/super/support");
});

// Super admin portal routes
if (superRoutesEnabled) {
  app.get("/super", (_req, res) => {
    res.redirect(302, "/super/overview");
  });

  app.get("/super/login", (_req, res) => {
    res.redirect(302, "/super/login/");
  });

  app.get("/super/login/", (_req, res) => {
    res.setHeader("Cache-Control", "no-store");
    renderPortalHtml(path.join(PUBLIC_DIR, "super", "login", "index.html"), PUBLIC_DIR)
      .then((html) => res.type("html").send(html))
      .catch(() => res.status(404).end());
  });

  app.get(
    [
      "/super/dashboard",
      "/super/overview",
      "/super/analytics",
      "/super/revenue",
      "/super/revenue/analytics",
      "/super/churches",
      "/super/church-portfolio",
      "/super/organizations",
      "/super/projects",
      "/super/onboarding",
      "/super/activation",
      "/super/bookings",
      "/super/growth-ops",
      "/super/jobs",
      "/super/growth-ops/jobs",
      "/super/transactions",
      "/super/funds",
      "/super/members",
      "/super/settings",
      "/super/audit-logs",
      "/super/revenue/funds",
      "/super/platform-control",
      "/super/platform-control/members",
      "/super/compliance",
    ],
    (_req, res) => {
      sendPortalShell(res, "super");
    }
  );

  app.get("/super/", (_req, res) => {
    res.redirect(302, "/super/overview");
  });

  app.get("/super/churches/:churchId", (_req, res) => {
    sendPortalShell(res, "super");
  });

  app.get("/super/church-portfolio/:churchId", (_req, res) => {
    sendPortalShell(res, "super");
  });

  app.get("/super/organizations/:organizationId", (_req, res) => {
    sendPortalShell(res, "super");
  });

  app.get(/^\/super(?:\/.*)?$/, (req, res, next) => {
    if (path.extname(req.path)) return next();
    return sendPortalShell(res, "super");
  });
}

// Search engines: only the public giving pages on this host are for indexing; portals and the API are not.
app.get("/robots.txt", (_req, res) => {
  res.type("text/plain").set("Cache-Control", "public, max-age=3600").send(
    ["User-agent: *", "Allow: /g/", "Allow: /assets/", "Allow: /brand/", "Allow: /api/public/", "Disallow: /", `Sitemap: ${normalizePublicApiBaseUrl()}/sitemap.xml`, ""].join("\n")
  );
});
app.get("/sitemap.xml", async (_req, res) => {
  try {
    const rows = await db.manyOrNone(
      `select join_code as "joinCode" from churches
       where coalesce(active, true) = true and coalesce(is_demo, false) = false and nullif(trim(coalesce(join_code, '')), '') is not null
       order by created_at asc`
    );
    const base = normalizePublicApiBaseUrl();
    const urls = rows.map((r) => `<url><loc>${escapeHtml(`${base}/g/${encodeURIComponent(String(r.joinCode).toUpperCase())}`)}</loc></url>`);
    res.type("application/xml").set("Cache-Control", "public, max-age=3600").send(
      `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${urls.join("")}</urlset>\n`
    );
  } catch (err) {
    console.error("[sitemap] error", err?.message || err);
    return res.status(500).end();
  }
});

// Serve the give landing page
app.get("/give", (req, res) => {
  sendGivePage(req, res);
});
app.get("/g/:joinCode", (req, res) => {
  sendGivePage(req, res);
});
// A church's rating and "where can we improve" form, from the link a sales rep sent (routes.public-feedback.js)
// A church login's new email is confirmed here, from the link sent to the new address (church-logins.js).
app.get("/f/e/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "church-login-email.html"));
});
// A church sends a sign-up document again from the link in its email (routes.onboarding-document-asks.js).
// Under /f/ because nginx already passes /f/ to the API.
app.get("/f/d/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "onboarding-documents.html"));
});
app.get("/f/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "feedback.html"));
});
// A supplier sends a quote or an invoice to a church from the link in its email or WhatsApp (Purchase, routes.purchase.js).
// Under /o/ because nginx already passes /o/ to the API.
app.get("/o/s/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "supplier.html"));
});
// A proposal a sales rep sent a church (routes.public-proposals.js)
app.get("/p/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "proposal.html"));
});
// Project shop order tracking (trackingUrl in /api/public/give/shop-orders)
app.get("/o/:orderRef", (_req, res) => {
  res.sendFile(ORDER_PAGE_PATH);
});

app.get("/forms/organizers/start", sendFormsPage);
app.get(/^\/forms\/o\/([^/]+)\/([^/]+)$/, sendFormsPage);
app.get(/^\/forms\/([^/]+)\/([^/]+)$/, sendFormsPage);

app.get("/jobs/:slug", (req, res) => {
  sendJobSharePage(req, res);
});

app.get("/api/public/projects/:projectId/cover-image", async (req, res) => {
  try {
    const projectId = normalizeMetaText(req.params?.projectId);
    if (!UUID_RE.test(projectId)) {
      return res.status(404).send("Image not found");
    }

    const row = await db.oneOrNone(
      `
      select
        cp.cover_image_url as "coverImageUrl",
        coalesce(cp.image_urls, '[]'::jsonb) as "imageUrls"
      from church_projects cp
      join churches c
        on c.id = cp.church_id
       and coalesce(c.active, true) = true
      where cp.id=$1
        and upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
        and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
        and (cp.starts_at is null or cp.starts_at <= now())
        and (cp.ends_at is null or cp.ends_at >= now())
      limit 1
      `,
      [projectId]
    );

    const image = [row?.coverImageUrl, ...coerceImageUrls(row?.imageUrls)]
      .map((value) => parseDataImage(value))
      .find((candidate) => candidate?.buffer?.length);
    if (!image?.buffer?.length) return res.status(404).send("Image not found");

    res.setHeader("Content-Type", image.mimeType);
    res.setHeader("Cache-Control", "public, max-age=3600");
    return res.status(200).send(image.buffer);
  } catch (err) {
    console.error("[public-project-cover-image]", err?.message || err);
    return res.status(500).send("Image unavailable");
  }
});

app.get("/api/public/church-life/events/:eventId/poster-image", async (req, res) => {
  try {
    const eventId = normalizeMetaText(req.params?.eventId);
    if (!UUID_RE.test(eventId)) {
      return res.status(404).send("Image not found");
    }

    const row = await db.oneOrNone(
      `
      select
        e.poster_url as "posterUrl",
        e.poster_data_url as "posterDataUrl"
      from church_events e
      join churches c
        on c.id = e.church_id
       and coalesce(c.active, true) = true
      where e.id = $1
        and e.status = 'PUBLISHED'
        and coalesce(e.ends_at, e.starts_at) >= now() - interval '1 day'
      limit 1
      `,
      [eventId]
    );

    const image = [row?.posterDataUrl, row?.posterUrl]
      .map((value) => parseDataImage(value))
      .find((candidate) => candidate?.buffer?.length);
    if (!image?.buffer?.length) return res.status(404).send("Image not found");

    res.setHeader("Content-Type", image.mimeType);
    res.setHeader("Cache-Control", "public, max-age=3600");
    return res.status(200).send(image.buffer);
  } catch (err) {
    console.error("[public-event-poster-image]", err?.message || err);
    return res.status(500).send("Image unavailable");
  }
});

// Shareable giving links page (payer flow)
app.get("/l/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "giving-link.html"));
});

// Auth routes exposed under multiple mounts to survive external prefixing
// Auth routes (keep mounts narrow so they don't intercept MVP open routes)
// Any write from a church drops that church's cached summaries (see summary-cache.js).
app.use("/api", summaryCacheInvalidator());
app.use("/api/auth", authRoutes);
app.use("/auth", authRoutes);
// Ratings from church pastors and admins, asked for by the sales reps (/f/<token>).
app.use("/api/public/feedback", publicFeedbackRoutes);
app.use("/api/public/onboarding-documents", publicDocumentAskRoutes);
app.use("/api/public/church-login-email", createChurchLoginEmailPublicRouter({ db, express }));
app.use("/api/public/proposals", publicProposalRoutes);
app.use("/api/public/broadcasts", createBroadcastPixelRouter({ db })); // owner messages: who opened them
app.use("/api/public", publicRoutes);
app.use("/api", notificationRoutes);
app.use("/api/admin/ai", aiRoutes);
app.use("/api", receiptRoutes);

// Development preview routes (root level for easier access)
if (process.env.NODE_ENV !== "production") {
  app.use("/invoice-preview", receiptRoutes);
  app.use("/email-template-preview", receiptRoutes);
}

function startNotificationJobsLoop() {
  const enabled = parseBool(process.env.NOTIFICATION_JOBS_ENABLED, false);
  if (!enabled) return;

  const tz = String(process.env.NOTIFICATION_TIMEZONE || "Africa/Johannesburg").trim() || "Africa/Johannesburg";
  const intervalMs = parseIntEnv("NOTIFICATION_JOBS_INTERVAL_MS", 60 * 1000);

  const run = async () => {
    try {
      const result = await runNotificationJobs({ tz });
      const birthdaysSent = Number(result?.jobs?.birthdays?.sent || 0);
      const cashSent = Number(result?.jobs?.cashReminder?.sent || 0);
      const checkInApologyReminderSent = Number(result?.jobs?.checkInApologyReminder?.sent || 0);
      const liveServiceCheckInSent = Number(result?.jobs?.liveServiceCheckIn?.sent || 0);
      const sundayMainServicesCreated = Number(result?.jobs?.sundayMainServiceAutoCreate?.created || 0);
      const connectGroupMeetingsCreated = Number(result?.jobs?.connectGroupMeetingAutoCreate?.created || 0);
      const connectGroupServicesLinked = Number(result?.jobs?.connectGroupMeetingAutoCreate?.linked || 0);
      const connectGroupReminderSent = Number(result?.jobs?.connectGroupServiceReminder?.sent || 0);
      const sundayMorningServiceReminderSent = Number(result?.jobs?.sundayMorningServiceReminder?.sent || 0);
      const sundayMorningServiceReminderSkipped = result?.jobs?.sundayMorningServiceReminder?.reason || null;
      const sundayMorningServiceCount = Number(result?.jobs?.sundayMorningServiceReminder?.serviceCount || 0);
      const sundayMorningEligibleRecipients = Number(result?.jobs?.sundayMorningServiceReminder?.eligibleRecipients || 0);
      const liveServiceCount = Number(result?.jobs?.liveServiceCheckIn?.serviceCount || 0);
      const liveServiceEligibleRecipients = Number(result?.jobs?.liveServiceCheckIn?.eligibleRecipients || 0);
      console.log("[jobs] notifications ran", {
        tz,
        sundayMainServicesCreated,
        connectGroupMeetingsCreated,
        connectGroupServicesLinked,
        sundayMorningServiceReminderSent,
        connectGroupReminderSent,
        sundayMorningServiceReminderSkipped,
        sundayMorningServiceCount,
        sundayMorningEligibleRecipients,
        birthdaysSent,
        cashSent,
        checkInApologyReminderSent,
        liveServiceCheckInSent,
        liveServiceCount,
        liveServiceEligibleRecipients,
      });
    } catch (err) {
      console.error("[jobs] notifications failed", err?.message || err);
    }
  };

  // Kick once at boot, then periodically.
  run();
  scheduleRecurring(run, intervalMs);
}

function startNotificationOutboxLoop() {
  const enabled = parseBool(process.env.NOTIFICATION_OUTBOX_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("NOTIFICATION_OUTBOX_INTERVAL_MS", 10 * 1000);
  const run = async () => {
    try {
      const result = await runNotificationOutboxJobs();
      if (!result?.processed) return;
      console.log("[jobs] notification outbox ran", {
        processed: Number(result?.processed || 0),
        sent: Number(result?.sent || 0),
        failed: Number(result?.failed || 0),
        retried: Number(result?.retried || 0),
      });
    } catch (err) {
      console.error("[jobs] notification outbox failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startChurchGrowthJobsLoop() {
  const enabled = parseBool(process.env.CHURCH_GROWTH_JOBS_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("CHURCH_GROWTH_JOBS_INTERVAL_MS", 15 * 60 * 1000);
  const run = async () => {
    try {
      const result = await runChurchGrowthJobs();
      if (result?.skipped) return;
      const processedChurches = Number(result?.processedChurches || 0);
      const totalFollowupsCreated = Number(result?.totalFollowupsCreated || 0);
      const volunteerReviewTransitions = Number(result?.volunteerTermReviews?.transitionedTerms || 0);
      const autoCampaignsSent = Number(result?.autoCampaigns?.sentCampaigns || 0);
      const autoCampaignsFailed = Number(result?.autoCampaigns?.failedCampaigns || 0);
      const eventServicesCreated = Number(result?.eventServiceSync?.totalServicesCreated || 0);
      if (
        !processedChurches &&
        !totalFollowupsCreated &&
        !volunteerReviewTransitions &&
        !autoCampaignsSent &&
        !autoCampaignsFailed &&
        !eventServicesCreated
      ) {
        return;
      }
      console.log("[jobs] church growth ran", {
        processedChurches,
        totalFollowupsCreated,
        volunteerReviewTransitions,
        autoCampaignsSent,
        autoCampaignsFailed,
        eventServicesCreated,
      });
    } catch (err) {
      console.error("[jobs] church growth failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startSubscriptionJobsLoop() {
  const enabled = parseBool(process.env.SUBSCRIPTION_JOBS_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("SUBSCRIPTION_JOBS_INTERVAL_MS", 15 * 60 * 1000);
  const limit = parseIntEnv("SUBSCRIPTION_JOBS_LIMIT", 1000);

  const run = async () => {
    try {
      const result = await runSubscriptionReconcileJobs({ limit });
      if (result?.skipped) return;
      const transitioned = Number(result?.transitioned || 0);
      const processed = Number(result?.processed || 0);
      const reminderEmailsSent = Number(result?.reminderEmailsSent || result?.reminderEmails?.sent || 0);
      const reminderEmailsFailed = Number(result?.reminderEmailsFailed || result?.reminderEmails?.failed || 0);
      const failureEmails = result?.failureEmails || {};
      if (!processed && !transitioned && !reminderEmailsSent && !reminderEmailsFailed && !failureEmails.sent && !failureEmails.failed) return;
      console.log("[jobs] subscription reconcile ran", {
        processed,
        transitioned,
        reminderEmailsSent,
        reminderEmailsFailed,
        failureEmails,
      });
    } catch (err) {
      console.error("[jobs] subscription reconcile failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startPaystackRecurringGivingJobsLoop() {
  const enabled = parseBool(process.env.PAYSTACK_RECURRING_JOBS_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("PAYSTACK_RECURRING_JOBS_INTERVAL_MS", 60 * 60 * 1000);
  const limit = parseIntEnv("PAYSTACK_RECURRING_JOBS_LIMIT", 25);

  const run = async () => {
    try {
      const result = await runPaystackRecurringGivingJobs({ limit });
      if (result?.skipped) return;
      const processed = Number(result?.processed || 0);
      const charged = Number(result?.charged || 0);
      const failed = Number(result?.failed || 0);
      if (!processed && !charged && !failed) return;
      console.log("[jobs] paystack recurring giving ran", { processed, charged, failed });
    } catch (err) {
      console.error("[jobs] paystack recurring giving failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startGrowthSubscriptionRetryJobsLoop() {
  const enabled = parseBool(process.env.GROWTH_SUBSCRIPTION_RETRY_JOBS_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("GROWTH_SUBSCRIPTION_RETRY_JOBS_INTERVAL_MS", 15 * 60 * 1000);
  const limit = parseIntEnv("GROWTH_SUBSCRIPTION_RETRY_JOBS_LIMIT", 25);
  const run = async () => {
    try {
      const result = await runGrowthSubscriptionRetryJobs({ limit });
      if (result?.skipped || !Number(result?.processed || 0)) return;
      console.log("[jobs] Growth subscription retries ran", result);
    } catch (err) {
      console.error("[jobs] Growth subscription retries failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startWebhookInboxLoop() {
  const enabled = parseBool(process.env.WEBHOOK_INBOX_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("WEBHOOK_INBOX_INTERVAL_MS", 10 * 1000);
  const provider = String(process.env.WEBHOOK_INBOX_PROVIDER || "paystack").trim().toLowerCase() || "paystack";
  const limit = parseIntEnv("WEBHOOK_INBOX_BATCH_SIZE", 20);
  const maxAttempts = parseIntEnv("WEBHOOK_INBOX_MAX_ATTEMPTS", 8);
  const retryBaseMs = parseIntEnv("WEBHOOK_INBOX_RETRY_BASE_MS", 15000);
  const lockTimeoutSeconds = parseIntEnv("WEBHOOK_INBOX_LOCK_TIMEOUT_SECONDS", 300);

  const run = async () => {
    try {
      const result = await runWebhookInboxJobs({ provider, limit, maxAttempts, retryBaseMs, lockTimeoutSeconds });
      if (!result?.processed) return;
      console.log("[jobs] webhook inbox ran", {
        provider,
        processed: Number(result?.processed || 0),
        succeeded: Number(result?.succeeded || 0),
        retries: Number(result?.retries || 0),
        failed: Number(result?.failed || 0),
        deadLettered: Number(result?.deadLettered || 0),
        idempotent: Number(result?.idempotent || 0),
      });
    } catch (err) {
      console.error("[jobs] webhook inbox failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startWebhookAlertLoop() {
  const enabled = parseBool(process.env.WEBHOOK_ALERT_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("WEBHOOK_ALERT_INTERVAL_MS", 60 * 1000);
  const provider = String(process.env.WEBHOOK_ALERT_PROVIDER || "paystack").trim().toLowerCase() || "paystack";
  const windowMinutes = parseIntEnv("WEBHOOK_ALERT_WINDOW_MINUTES", 15);
  const deadLetterThreshold = parseIntEnv("WEBHOOK_ALERT_DEAD_LETTER_THRESHOLD", 5);
  const deadLetterCriticalThreshold = parseIntEnv("WEBHOOK_ALERT_DEAD_LETTER_CRITICAL_THRESHOLD", 20);
  const notifyCooldownMinutes = parseIntEnv("WEBHOOK_ALERT_NOTIFY_COOLDOWN_MINUTES", 60);
  const sampleLimit = parseIntEnv("WEBHOOK_ALERT_SAMPLE_LIMIT", 200);

  const run = async () => {
    try {
      const result = await runWebhookDeadLetterAlertJobs({
        provider,
        windowMinutes,
        deadLetterThreshold,
        deadLetterCriticalThreshold,
        notifyCooldownMinutes,
        sampleLimit,
      });
      if (!result?.scannedRows && !result?.opened && !result?.updated && !result?.resolved && !result?.notified) return;
      console.log("[jobs] webhook dead-letter alert ran", {
        provider,
        scannedRows: Number(result?.scannedRows || 0),
        activeScopes: Number(result?.activeScopes || 0),
        opened: Number(result?.opened || 0),
        updated: Number(result?.updated || 0),
        resolved: Number(result?.resolved || 0),
        notified: Number(result?.notified || 0),
      });
    } catch (err) {
      console.error("[jobs] webhook dead-letter alert failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startPaymentIntentReconcileLoop() {
  const enabled = parseBool(process.env.PAYMENT_INTENT_RECONCILE_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("PAYMENT_INTENT_RECONCILE_INTERVAL_MS", 60 * 1000);
  const provider = String(process.env.PAYMENT_INTENT_RECONCILE_PROVIDER || "paystack").trim().toLowerCase() || "paystack";
  const staleMinutes = parseIntEnv("PAYMENT_INTENT_RECONCILE_STALE_MINUTES", 30);
  const limit = parseIntEnv("PAYMENT_INTENT_RECONCILE_BATCH_SIZE", 25);
  const criticalAfterMinutes = parseIntEnv("PAYMENT_INTENT_RECONCILE_CRITICAL_AFTER_MINUTES", 180);
  const useGatewayStatus = parseBool(process.env.PAYMENT_INTENT_RECONCILE_USE_GATEWAY_STATUS, true);

  const run = async () => {
    try {
      const result = await runPaymentIntentReconciliationJobs({
        provider,
        staleMinutes,
        limit,
        criticalAfterMinutes,
        useGatewayStatus,
      });
      if (!result?.scanned && !result?.reconciled && !result?.flagged && !result?.gatewayErrors) return;
      console.log("[jobs] payment intent reconcile ran", {
        provider,
        scanned: Number(result?.scanned || 0),
        reconciled: Number(result?.reconciled || 0),
        reconciledPaid: Number(result?.reconciledPaid || 0),
        reconciledTerminal: Number(result?.reconciledTerminal || 0),
        flagged: Number(result?.flagged || 0),
        resolvedIncidents: Number(result?.resolvedIncidents || 0),
        gatewayErrors: Number(result?.gatewayErrors || 0),
      });
    } catch (err) {
      console.error("[jobs] payment intent reconcile failed", err?.message || err, err?.stack);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startPayoutPollerLoop() {
  const enabled = parseBool(process.env.PAYOUT_POLLER_ENABLED, true);
  if (!enabled) return;

  const intervalMs = parseIntEnv("PAYOUT_POLLER_INTERVAL_MS", 2 * 60 * 60 * 1000);
  const run = async () => {
    try {
      const result = await runPayoutPoller();
      const checkedChurches = Number(result?.checkedChurches || 0);
      const checkedPayouts = Number(result?.checkedPayouts || 0);
      const driftCount = Number(result?.driftCount || 0);
      if (!checkedChurches && !checkedPayouts && !driftCount) return;
      console.log("[jobs] payout poller ran", { checkedChurches, checkedPayouts, driftCount });
    } catch (err) {
      console.error("[jobs] payout poller failed", err?.message || err);
    }
  };

  run();
  scheduleRecurring(run, intervalMs);
}

function startPayoutReconciliationLoop() {
  const enabled = parseBool(process.env.PAYOUT_RECONCILIATION_ENABLED, true);
  if (!enabled) return;

  const run = async () => {
    try {
      const result = await runPayoutReconciliation();
      if (!result?.driftCount && !result?.alertCount && !result?.warnCount) return;
      console.log("[jobs] payout reconciliation ran", result);
    } catch (err) {
      console.error("[jobs] payout reconciliation failed", err?.message || err);
    }
  };

  scheduleDailySast(run, 2, 0);
}

// WAPPoint's record of each card gift and payout against ours, nightly at 02:15 (2026-11-09), and again at 12:30
// (2026-11-23): WAPPoint loads a day's sales the next business day at about 11:00, so the midday run matches them the
// same day instead of the night after. Off until the servers have WAPPOINT_CHECK_ENABLED=1 and WAPPOINT_API_TOKEN.
function startWappointCheckLoop() {
  if (!wappointCheckConfig().ready) return;
  const run = async () => {
    try { console.log("[jobs] wappoint check ran", JSON.stringify(await runWappointCheck({ db }))); }
    catch (err) { console.error("[jobs] wappoint check failed", err?.message || err); }
  };
  scheduleDailySast(run, 2, 15);
  scheduleDailySast(run, 12, 30);
}

// Paystack's record of each gift against ours, nightly at 03:30 (batch 3, 2026-10-09)
// Tap on Phone gifts the app never reported back: ask Halo every minute (2026-11-10)
function startHaloSweepLoop() {
  const run = async () => {
    try { const r = await sweepHaloGifts(); if (r.paid) console.log("[jobs] halo sweep", r); }
    catch (err) { console.error("[jobs] halo sweep failed", err?.message || err); }
  };
  const timer = setInterval(run, 60 * 1000); if (!keepJobTimersReferenced) timer.unref();
  setTimeout(run, 15000).unref?.();
}

function startPaystackFeeCheckLoop() {
  if (!parseBool(process.env.PAYSTACK_FEE_CHECK_ENABLED, true)) return;
  const run = async () => {
    try { console.log("[jobs] paystack fee check ran", await runPaystackFeeCheck({ days: 3 })); }
    catch (err) { console.error("[jobs] paystack fee check failed", err?.message || err); }
  };
  scheduleDailySast(run, 3, 30);
}

// the portals still render, checked nightly at 05:30 before the morning check (batch 4, 2026-10-09)
function startPageCheckLoop() {
  if (!parseBool(process.env.PAGE_CHECK_ENABLED, true)) return;
  const run = async () => {
    try { const r = await runPageCheck(); console.log("[jobs] page check ran", { pages: r.pages, assets: r.assets, failures: r.failures.length }); }
    catch (err) { console.error("[jobs] page check failed", err?.message || err); }
  };
  scheduleDailySast(run, 5, 30);
}
// Purchase: contracts whose notice day has come and supplier documents about to expire, to the church office at 07:15
function startPurchaseRemindersLoop() {
  if (!parseBool(process.env.PURCHASE_REMINDERS_ENABLED, true)) return;
  const run = async () => {
    try { console.log("[jobs] purchase reminders ran", await runPurchaseReminders()); }
    catch (err) { console.error("[jobs] purchase reminders failed", err?.message || err); }
    // recurring expenses whose day has come become pending expenses for approval (gaps batch B)
    try { console.log("[jobs] recurring expenses ran", await runRecurringExpenses()); }
    catch (err) { console.error("[jobs] recurring expenses failed", err?.message || err); }
  };
  scheduleDailySast(run, 7, 15);
}
// the data-retention policy's monthly clean-up, on the 1st at 04:00
function startRetentionLoop() {
  if (!parseBool(process.env.RETENTION_JOB_ENABLED, true)) return;
  const run = async () => {
    const day = new Date(new Date().toLocaleString("en-US", { timeZone: "Africa/Johannesburg" })).getDate();
    if (day !== 1) return;
    try { console.log("[jobs] retention ran", await runRetention()); }
    catch (err) { console.error("[jobs] retention failed", err?.message || err); }
  };
  scheduleDailySast(run, 4, 0);
}

// church replies from the CRM mailbox onto the timeline, every five minutes (2026-10-09)
function startCrmMailInboxLoop() {
  if (!parseBool(process.env.CRM_MAIL_INBOX_ENABLED, true) || !process.env.GMAIL_CRM_SERVICE_ACCOUNT_BASE64) return;
  const run = async () => {
    try { const r = await runCrmMailInbox(); if (r.seen || r.error) console.log("[jobs] crm mail inbox", r); }
    catch (err) { console.error("[jobs] crm mail inbox failed", err?.message || err); }
  };
  const timer = setInterval(run, 5 * 60 * 1000); if (!keepJobTimersReferenced) timer.unref();
  setTimeout(run, 20000).unref?.();
}

// app downloads from Google Play and the App Store into app_store_daily, every six hours (2026-10-15)
function startAppStoreStatsLoop() {
  if (!parseBool(process.env.APP_STORE_STATS_ENABLED, true)) return;
  const run = async () => {
    try { console.log("[jobs] app store stats", JSON.stringify(await runAppStoreStats())); }
    catch (err) { console.error("[jobs] app store stats failed", err?.message || err); }
  };
  const timer = setInterval(run, 6 * 3600 * 1000); if (!keepJobTimersReferenced) timer.unref();
  setTimeout(run, 90 * 1000).unref?.();
}

function startSuperPayoutDigestLoop() {
  const enabled = parseBool(process.env.PAYOUT_SUPER_DIGEST_ENABLED, true);
  if (!enabled) return;

  const run = async () => {
    try {
      await runSuperPayoutDigestJob();
      console.log("[jobs] super payout digest ran");
    } catch (err) {
      console.error("[jobs] super payout digest failed", err?.message || err);
    }
  };

  scheduleDailySast(run, 18, 0);
}

function startSalesDigestLoop() {
  if (!parseBool(process.env.SALES_DIGEST_ENABLED, true)) return;
  const hour = Math.min(Math.max(Number(process.env.SALES_DIGEST_HOUR_LOCAL) || 7, 0), 23);
  const run = async () => {
    try {
      const result = await runSalesDailyDigest();
      if (result?.sent) console.log("[jobs] sales digest ran", result);
    } catch (err) {
      console.error("[jobs] sales digest failed", err?.message || err);
    }
  };
  scheduleDailySast(run, hour, 0);
  // the owner's evening email: what each rep did today (founder 2026-10-06), at 18:00
  const teamHour = Math.min(Math.max(Number(process.env.SALES_TEAM_EMAIL_HOUR_LOCAL) || 18, 0), 23);
  scheduleDailySast(async () => {
    try {
      const result = await runTeamDayEmail();
      if (result?.sent) console.log("[jobs] team day email ran", result);
    } catch (err) {
      console.error("[jobs] team day email failed", err?.message || err);
    }
  }, teamHour, 0);
  // the owner's Lead health email, Mondays at 07:30 (founder 2026-10-17)
  scheduleDailySast(async () => {
    try {
      const result = await runLeadHealthWeekly();
      if (result?.sent) console.log("[jobs] lead health email ran", result);
    } catch (err) {
      console.error("[jobs] lead health email failed", err?.message || err);
    }
  }, 7, 30);
  // kept promises (founder 2026-11-16): every five minutes the reps are reminded of what they promised a church (the
  // evening before a demo or visit, an hour before, when a promised step is due, two hours late) and at 17:00 the owner
  // hears what was not done. One server at a time (advisory lock); each nudge is claimed on its promise, so it goes once.
  if (parseBool(process.env.SALES_PROMISE_REMINDERS_ENABLED, true)) {
    const link = `${String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/^https?:\/\//, "").replace(/\/+$/, "")}/super/sales`;
    const whatsapp = parseBool(process.env.SALES_PROMISE_WHATSAPP_ENABLED, true)
      ? async ({ to, firstName, summary }) => (resolveTwilioContentSid("sales_pipeline_reminder") ? sendWhatsAppContentViaTwilio({ to, templateKey: "sales_pipeline_reminder", vars: { firstName, summary, link } }) : { ok: false, skipped: true })
      : null;
    const tick = async () => {
      let locked = false;
      try {
        locked = (await db.one(`select pg_try_advisory_lock(hashtext('churpay_sales_promises')) as ok`)).ok;
        if (!locked) return;
        const result = await runPromiseReminders(db, { whatsapp });
        if (result.eve + result.hour + result.due + result.late + result.owner) console.log("[jobs] promise reminders", result);
      } catch (err) {
        if (err?.code !== "42P01") console.error("[jobs] promise reminders failed", err?.message || err);
      } finally {
        if (locked) await db.none(`select pg_advisory_unlock(hashtext('churpay_sales_promises'))`).catch(() => {});
      }
    };
    const timer = setInterval(tick, 5 * 60 * 1000); if (!keepJobTimersReferenced) timer.unref();
    setTimeout(tick, 2 * 60 * 1000).unref?.();
  }
  // each rep's week and the team's, Mondays at 07:15 (founder 2026-10-25)
  scheduleDailySast(async () => {
    try {
      const result = await runRepReviewWeekly();
      if (result?.sent) console.log("[jobs] rep review email ran", result);
    } catch (err) {
      console.error("[jobs] rep review email failed", err?.message || err);
    }
  }, 7, 15);
}

// The owner's ops reports by email (src/ops-reports.js): morning health daily at 07:00, Sunday watch at 07/09/11/13,
// the Monday report at 08:00. They only read; a slot is claimed in ops_report_log so each sends once.
function startOpsReportsLoop() {
  if (!parseBool(process.env.OPS_REPORTS_ENABLED, true)) return;
  const run = (kind, onlyDay = null) => async () => {
    if (onlyDay !== null && sastParts().day !== onlyDay) return;
    const result = await runOpsReport(kind).catch((err) => ({ ok: false, error: err?.message || err }));
    if (result?.ok === false) console.error(`[jobs] ops report ${kind} failed`, result.error);
    else if (result?.sent) console.log(`[jobs] ops report ${kind} sent`, result.slot);
  };
  scheduleDailySast(run("daily"), 7, 0);
  for (const hour of [7, 9, 11, 13]) scheduleDailySast(run("sunday", 0), hour, 2);
  scheduleDailySast(run("weekly", 1), 8, 0);
}

const demoModeEnabled = parseBool(process.env.DEMO_MODE, false);
if (demoModeEnabled) {
  // Demo-only open transactions routes intentionally mounted before protected payments router.
  app.get("/api/churches/me/transactions", requireAuth, async (req, res) => {
    try {
      const churchId = "09f9c0f2-c1b0-481b-8058-67853fb9b9dd";
      const limit = Math.min(Number(req.query.limit || 50), 200);
      const offset = Math.max(Number(req.query.offset || 0), 0);

      const sql = `
        select
          t.id,
          t.reference,
          t.amount,
          t.channel,
          t.created_at as "createdAt",
          pi.member_name as "memberName",
          pi.member_phone as "memberPhone",
          f.id as "fundId",
          f.code as "fundCode",
          f.name as "fundName"
        from transactions t
        join funds f on f.id = t.fund_id
        left join payment_intents pi on pi.id = t.payment_intent_id
        where t.church_id = $1
        order by t.created_at desc
        limit $2 offset $3;
      `;

      const { rows } = await db.query(sql, [churchId, limit, offset]);

      res.json({
        transactions: rows,
        meta: { limit, offset, count: rows.length },
      });
    } catch (err) {
      console.error("[transactions:me] demo error", err);
      res.status(500).json({ error: "Failed to load transactions" });
    }
  });

  app.get("/api/churches/:id/transactions", requireAuth, async (req, res) => {
    try {
      const churchId = req.params.id;

      // Demo safety: allow only demo church
      if (churchId !== "09f9c0f2-c1b0-481b-8058-67853fb9b9dd") {
        return res.status(403).json({ error: "Demo only" });
      }

      const limit = Math.min(Number(req.query.limit || 50), 200);
      const offset = Math.max(Number(req.query.offset || 0), 0);

      const sql = `
        select
          t.id,
          t.reference,
          t.amount,
          t.channel,
          t.created_at as "createdAt",
          pi.member_name as "memberName",
          pi.member_phone as "memberPhone",
          f.id as "fundId",
          f.code as "fundCode",
          f.name as "fundName"
        from transactions t
        join funds f on f.id = t.fund_id
        left join payment_intents pi on pi.id = t.payment_intent_id
        where t.church_id = $1
        order by t.created_at desc
        limit $2 offset $3;
      `;

      const { rows } = await db.query(sql, [churchId, limit, offset]);

      res.json({
        transactions: rows,
        meta: { limit, offset, count: rows.length },
      });
    } catch (err) {
      console.error("[transactions] demo error", err);
      res.status(500).json({ error: "Failed to load transactions" });
    }
  });
}
app.use("/api/card-machine", cardMachineRoutes); // church card machines (WAPPoint terminals)
app.use("/api", payments);
app.use("/api", receiptRoutes);
if (superRoutesEnabled) {
  app.use("/api/super", superRoutes);
}
// passkeys (Face ID / Touch ID / Windows Hello) for every portal sign-in
app.use("/api/passkeys", createPasskeysRouter());
app.use("/webhooks", webhooks);

// 404 catch-all. A person who opens a page that is not there gets a page, not raw data (2026-11-27 break test);
// the apps and the portals' own requests still get the short answer they read.
let notFoundPage = null;
function answerNotFound(req, res) {
  const wantsPage = req.method === "GET" && !/^\/(api|webhooks|auth)(\/|$)/.test(req.path || "") && String(req.headers?.accept || "").includes("text/html");
  if (!wantsPage) return res.status(404).json({ error: "Not found" });
  try {
    if (notFoundPage === null) notFoundPage = readNotFoundPageFile(new URL("../public/not-found.html", import.meta.url), "utf8");
    return res.status(404).type("html").send(notFoundPage);
  } catch (_err) {
    return res.status(404).json({ error: "Not found" });
  }
}
app.use(answerNotFound);

// Global error handler.
app.use((err, req, res, next) => {
  // an address that cannot be read (a broken % code) is a page that is not there, not a crash
  if (err instanceof URIError || /Failed to decode param/i.test(String(err?.message || ""))) return answerNotFound(req, res);
  if (err?.type === "entity.too.large" || Number(err?.status) === 413) return res.status(413).json({ error: "That is too large to send." });
  console.error("[server] unhandled error:", err?.message || err);
  res.status(err.status || 500).json({ error: "Internal server error" });
});
const PORT = process.env.PORT || 3001;

async function boot() {
  await assertPaymentSchemaReady();
  if (runBackgroundJobs) {
    startNotificationJobsLoop();
    startNotificationOutboxLoop();
    startChurchGrowthJobsLoop();
    startSubscriptionJobsLoop();
    startGrowthSubscriptionRetryJobsLoop();
    startPaystackRecurringGivingJobsLoop();
    startWebhookInboxLoop();
    startWebhookAlertLoop();
    startPaymentIntentReconcileLoop();
    startPayoutPollerLoop();
    startPayoutReconciliationLoop();
    startSuperPayoutDigestLoop();
    startPaystackFeeCheckLoop();
    startWappointCheckLoop();
    startHaloSweepLoop();
    startPageCheckLoop();
    startPurchaseRemindersLoop();
    startCrmMailInboxLoop();
    startAppStoreStatsLoop();
    startRetentionLoop();
    startSalesDigestLoop();
    startOpsReportsLoop();
    // once per start: households saved before 2026-09-27 without an address take their head's (idempotent)
    setTimeout(() => {
      import("./households.js")
        .then(({ fillMissingHouseholdAddresses }) => fillMissingHouseholdAddresses(db))
        .then((n) => console.log(`[households] filled the address of ${n} household${n === 1 ? "" : "s"} from a member's profile`))
        .catch((err) => console.error("[households] fill addresses", err?.message || err));
    }, 20000);
  } else {
    console.log("[runtime] background jobs disabled for api-only role");
  }

  if (runApiServer) {
    // In production nginx is the only caller, so listen on the loopback address only; elsewhere (emulators, phones on
    // the same Wi-Fi) the API has to be reachable from other machines. HOST overrides either way.
    const LISTEN_HOST = String(process.env.HOST || "").trim() || (process.env.NODE_ENV === "production" ? "127.0.0.1" : "0.0.0.0");
    app.listen(PORT, LISTEN_HOST, () => {
      console.log(`Churpay API running on ${LISTEN_HOST}:${PORT}`);
      console.log(`[runtime] role=${runtimeRole || "all"} api=true jobs=${runBackgroundJobs}`);
    });
  } else {
    console.log(`[runtime] worker role active (api listener disabled, jobs=${runBackgroundJobs})`);
  }
}

boot().catch((err) => {
  console.error(err?.code === "MIGRATION_DRIFT" ? err.message : "[bootstrap] failed", err?.stack || err);
  process.exit(1);
});
