import "dotenv/config";
import express from "express";
import path from "path";
import cors from "cors";
import compression from "compression";
import jwt from "jsonwebtoken";
import { createHash } from "node:crypto";
import payments from "./routes.payments.js";
import webhooks from "./routes.webhooks.js";
import superRoutes from "./routes.super.js";
import publicRoutes from "./routes.public.js";
import authRoutes from "./routes.auth.js";
import receiptRoutes from "./routes.receipts.js";
import notificationRoutes from "./routes.notifications.js";
import { runNotificationJobs, runNotificationOutboxJobs } from "./notification-jobs.js";
import { runChurchGrowthJobs } from "./church-growth-jobs.js";
import { runSubscriptionReconcileJobs } from "./subscription-jobs.js";
import { runWebhookInboxJobs } from "./payment-webhook-jobs.js";
import { runWebhookDeadLetterAlertJobs } from "./payment-webhook-alert-jobs.js";
import { runPaymentIntentReconciliationJobs } from "./payment-intent-reconcile-jobs.js";
import { runPaystackRecurringGivingJobs } from "./recurring-giving-jobs.js";
import { runPayoutPoller } from "./jobs/payout-poller.js";
import { runPayoutReconciliation, runSuperPayoutDigestJob } from "./jobs/payout-reconciliation.js";
import { assertPaymentSchemaReady } from "./payments/payment-drift-guard.js";
import { db } from "./db.js";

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
app.options("*", cors(corsOptions));
app.use(
  compression({
    threshold: 1024,
    filter: (req, res) => {
      if (req.headers["x-no-compression"]) return false;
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
      "font-src 'self' data: https://fonts.gstatic.com; img-src 'self' data: blob: https:; " +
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
  return express.json({ limit: jsonBodyLimit })(req, res, next);
});

// Do not pre-parse PayFast ITN as urlencoded; that route captures raw body for signature.
app.use((req, res, next) => {
  if (req.originalUrl.startsWith("/webhooks/payfast/itn")) return next();
  if (req.originalUrl.startsWith("/webhooks/payfast/subscription")) return next();
  if (req.originalUrl.startsWith("/webhooks/paystack")) return next();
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
const globalRateAuthMultiplier = parseIntEnv("RATE_LIMIT_AUTH_MULTIPLIER", 4);
const globalRateChurchMultiplier = parseIntEnv("RATE_LIMIT_CHURCH_MULTIPLIER", 2);
const authRateWindowMs = parseIntEnv("AUTH_RATE_LIMIT_WINDOW_MS", 15 * 60 * 1000);
const authRateMax = parseIntEnv("AUTH_RATE_LIMIT_MAX", 30);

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
      return max;
    },
    skip: (req) => req.path === "/health" || req.path === "/api/health",
  })
);

// Compatibility layer while we migrate church* -> organization* paths.
app.use(["/api", "/auth"], applyOrganizationPathAliases);

const authRateLimiter = createRateLimiter({
  windowMs: authRateWindowMs,
  max: authRateMax,
  keyPrefix: "auth:",
  maxBuckets: authRateBucketMax,
});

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
app.get("/public/event-register.html", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "event-register.html"));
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

// Serve static files from public directory.
// Admin/super portals are no-store to prevent stale UI bundles in webviews.
app.use(
  express.static(PUBLIC_DIR, {
    setHeaders: (res, filePath) => {
      const relPath = path.relative(PUBLIC_DIR, filePath).replace(/\\/g, "/");
      const isPortalAsset = relPath.startsWith("admin/") || relPath.startsWith("super/");
      if (!isPortalAsset) return;

      const isHtml = relPath.endsWith(".html");
      if (isHtml) {
        // Keep HTML non-cacheable to ensure shell updates are always picked up.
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
  return res.sendFile(path.join(PUBLIC_DIR, portal, "index.html"), (err) => {
    if (err) res.status(err?.statusCode || 404).end();
  });
}

app.get(
  [
    "/admin/home",
    "/admin/finance",
    "/admin/finance/giving-analytics",
    "/admin/finance/statements",
    "/admin/finance/funds",
    "/admin/projects",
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

// Super admin portal routes
if (superRoutesEnabled) {
  app.get("/super", (_req, res) => {
    res.redirect(302, "/super/overview");
  });

  app.get("/super/login", (_req, res) => {
    res.redirect(302, "/super/login/");
  });

  app.get("/super/login/", (_req, res) => {
    res.sendFile(path.join(process.cwd(), "public", "super", "login", "index.html"));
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

function normalizePublicBaseUrl(value, fallback) {
  return String(value || fallback || "").trim().replace(/\/+$/, "");
}

function htmlEscape(value) {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function normalizePreviewText(value, max = 240) {
  return String(value || "").replace(/\s+/g, " ").trim().slice(0, max);
}

function normalizePreviewProjectKey(value) {
  return String(value || "").trim().toLowerCase().slice(0, 140);
}

function getPreviewImageCandidates(project) {
  const images = [];
  if (project?.coverImageUrl) images.push(project.coverImageUrl);
  const raw = project?.imageUrls;
  if (Array.isArray(raw)) {
    images.push(...raw);
  } else if (typeof raw === "string" && raw.trim()) {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) images.push(...parsed);
    } catch (_) {
      images.push(raw);
    }
  }
  return images.map((item) => String(item || "").trim()).filter(Boolean);
}

function requestBaseUrl(req) {
  return `${req.protocol}://${req.get("host")}`;
}

function absolutePreviewUrl(req, value) {
  const url = String(value || "").trim();
  if (!url) return "";
  if (/^https?:\/\//i.test(url)) return url;
  if (url.startsWith("//")) return `https:${url}`;
  const apiBase = normalizePublicBaseUrl(process.env.PUBLIC_BASE_URL, requestBaseUrl(req));
  if (url.startsWith("/")) return `${apiBase}${url}`;
  return `${apiBase}/${url}`;
}

async function loadProjectPreview(joinCode, projectKey) {
  const normalizedJoinCode = String(joinCode || "").trim();
  const normalizedProjectKey = normalizePreviewProjectKey(projectKey);
  if (!normalizedJoinCode || !normalizedProjectKey) return null;

  return db.oneOrNone(
    `
    select
      cp.id,
      cp.title,
      cp.slug,
      cp.summary,
      cp.story,
      cp.cover_image_url as "coverImageUrl",
      coalesce(cp.image_urls, '[]'::jsonb) as "imageUrls",
      c.name as "churchName",
      c.join_code as "joinCode",
      f.code as "fundCode"
    from churches c
    join church_projects cp
      on cp.church_id = c.id
    left join funds f
      on f.id = cp.fund_id
    where upper(c.join_code) = upper($1)
      and coalesce(c.active, true) = true
      and upper(coalesce(cp.status, 'DRAFT')) = 'APPROVED'
      and upper(coalesce(cp.visibility, 'PUBLIC')) = 'PUBLIC'
      and (cp.starts_at is null or cp.starts_at <= now())
      and (cp.ends_at is null or cp.ends_at >= now())
      and (lower(cp.slug) = $2 or cp.id::text = $2)
    limit 1
    `,
    [normalizedJoinCode, normalizedProjectKey]
  );
}

function buildProjectStoryTarget(project) {
  const webBase = normalizePublicBaseUrl(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL, "https://churpay.com");
  const projectKey = String(project?.slug || project?.id || "").trim();
  const params = new URLSearchParams();
  if (projectKey) params.set("project", projectKey);
  return `${webBase}/projects${params.toString() ? `?${params.toString()}` : ""}`;
}

function buildProjectPreviewHtml(req, project) {
  const title = normalizePreviewText(project?.title, 90) || "Church project";
  const churchName = normalizePreviewText(project?.churchName, 90);
  const summary =
    normalizePreviewText(project?.summary, 260) ||
    normalizePreviewText(project?.story, 260) ||
    "See the project story and give securely with Churpay.";
  const targetUrl = buildProjectStoryTarget(project);
  const projectKey = String(project?.slug || project?.id || "").trim();
  const imageCandidates = getPreviewImageCandidates(project);
  const directImage = imageCandidates.find((image) => !/^data:/i.test(image));
  const fallbackLogo = `${normalizePublicBaseUrl(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL, "https://churpay.com")}/assets/churpay-logo-500x250.png`;
  const imageUrl = directImage
    ? absolutePreviewUrl(req, directImage)
    : `${requestBaseUrl(req)}/g/${encodeURIComponent(String(project?.joinCode || ""))}/project-image?project=${encodeURIComponent(projectKey)}`;
  const previewUrl = `${requestBaseUrl(req)}${req.originalUrl || req.url || ""}`;
  const safeTitle = churchName ? `${title} | ${churchName}` : `${title} | Churpay`;

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>${htmlEscape(safeTitle)}</title>
  <meta name="description" content="${htmlEscape(summary)}" />
  <meta property="og:type" content="website" />
  <meta property="og:site_name" content="Churpay" />
  <meta property="og:title" content="${htmlEscape(safeTitle)}" />
  <meta property="og:description" content="${htmlEscape(summary)}" />
  <meta property="og:image" content="${htmlEscape(imageUrl || fallbackLogo)}" />
  <meta property="og:image:secure_url" content="${htmlEscape(imageUrl || fallbackLogo)}" />
  <meta property="og:url" content="${htmlEscape(previewUrl)}" />
  <meta name="twitter:card" content="summary_large_image" />
  <meta name="twitter:title" content="${htmlEscape(safeTitle)}" />
  <meta name="twitter:description" content="${htmlEscape(summary)}" />
  <meta name="twitter:image" content="${htmlEscape(imageUrl || fallbackLogo)}" />
  <link rel="canonical" href="${htmlEscape(targetUrl)}" />
  <meta http-equiv="refresh" content="0;url=${htmlEscape(targetUrl)}" />
</head>
<body>
  <main>
    <h1>${htmlEscape(safeTitle)}</h1>
    <p>${htmlEscape(summary)}</p>
    <p><a href="${htmlEscape(targetUrl)}">Open project story</a></p>
  </main>
</body>
</html>`;
}

// Serve the give landing page
app.get("/give", (req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "give.html"));
});

app.get("/g/:joinCode/project-image", async (req, res) => {
  try {
    const project = await loadProjectPreview(req.params.joinCode, req.query?.project);
    const [image] = getPreviewImageCandidates(project);
    if (!project || !image) {
      return res.redirect(302, "https://churpay.com/assets/churpay-logo-500x250.png");
    }

    if (/^data:([^;,]+);base64,(.+)$/i.test(image)) {
      const [, mime, payload] = image.match(/^data:([^;,]+);base64,(.+)$/i);
      const buffer = Buffer.from(payload, "base64");
      res.set("Cache-Control", "public, max-age=3600");
      res.type(mime);
      return res.send(buffer);
    }

    return res.redirect(302, absolutePreviewUrl(req, image));
  } catch (err) {
    console.error("[project-preview-image]", err?.message || err);
    return res.redirect(302, "https://churpay.com/assets/churpay-logo-500x250.png");
  }
});

app.get("/g/:joinCode", async (req, res) => {
  if (String(req.query?.story || "") === "1" && req.query?.project) {
    try {
      const project = await loadProjectPreview(req.params.joinCode, req.query.project);
      if (project) {
        res.set("Cache-Control", "public, max-age=300");
        res.type("html");
        return res.send(buildProjectPreviewHtml(req, project));
      }
    } catch (err) {
      console.error("[project-preview]", err?.message || err);
    }
  }
  res.sendFile(path.join(process.cwd(), "public", "give.html"));
});

// Shareable giving links page (payer flow)
app.get("/l/:token", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "giving-link.html"));
});

// Auth routes exposed under multiple mounts to survive external prefixing
// Auth routes (keep mounts narrow so they don't intercept MVP open routes)
app.use("/api/auth", authRoutes);
app.use("/auth", authRoutes);
app.use("/api/public", publicRoutes);
app.use("/api", notificationRoutes);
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
      if (!processed && !transitioned && !reminderEmailsSent && !reminderEmailsFailed) return;
      console.log("[jobs] subscription reconcile ran", {
        processed,
        transitioned,
        reminderEmailsSent,
        reminderEmailsFailed,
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
app.use("/api", payments);
app.use("/api", receiptRoutes);
if (superRoutesEnabled) {
  app.use("/api/super", superRoutes);
}
app.use("/webhooks", webhooks);

// 404 catch-all for API routes.
app.use((req, res) => {
  res.status(404).json({ error: "Not found" });
});

// Global error handler.
app.use((err, req, res, next) => {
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
    startPaystackRecurringGivingJobsLoop();
    startWebhookInboxLoop();
    startWebhookAlertLoop();
    startPaymentIntentReconcileLoop();
    startPayoutPollerLoop();
    startPayoutReconciliationLoop();
    startSuperPayoutDigestLoop();
  } else {
    console.log("[runtime] background jobs disabled for api-only role");
  }

  if (runApiServer) {
    app.listen(PORT, "0.0.0.0", () => {
      console.log(`Churpay API running on port ${PORT}`);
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
