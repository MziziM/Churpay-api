// Error tracking without a third party: every console.error, crash, unhandled rejection and 5xx answer is grouped by
// fingerprint in app_error_events, and the owner is emailed when a new one appears (or a fixed one comes back).
// It must never make things worse: every path here swallows its own failures and nothing awaits it.
import crypto from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";

const requestContext = new AsyncLocalStorage();
const originalConsoleError = console.error.bind(console);
const MAX_PER_MINUTE = 60;
const MAX_ALERTS_PER_HOUR = 6;
const REALERT_AFTER_MS = 6 * 60 * 60 * 1000;
let installed = false;
let source = "api";
let windowStart = 0, windowCount = 0;
let alertWindowStart = 0, alertCount = 0;
let recording = false;

const clip = (value, max) => String(value ?? "").slice(0, max);

/** The message with the parts that change every time taken out, so the same error always groups together. */
export function normalizeErrorMessage(message) {
  return clip(message, 600)
    .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, "<id>")
    .replace(/\b[\w.+-]+@[\w-]+\.[\w.-]+\b/g, "<email>")
    .replace(/\b\d{4}-\d{2}-\d{2}[T ][\d:.]+Z?\b/g, "<time>")
    .replace(/\b\d{3,}\b/g, "<n>")
    .replace(/\s+/g, " ")
    .trim();
}

export function errorFingerprint({ source: src, tag, message }) {
  return crypto.createHash("sha1").update(`${src}|${tag || ""}|${normalizeErrorMessage(message)}`).digest("hex");
}

/** Turn console.error's arguments into a tag ("[area] what"), a message and a stack. */
export function describeConsoleError(args) {
  const parts = []; let stack = ""; let tag = "";
  for (const arg of args) {
    if (arg instanceof Error) { parts.push(arg.message); stack = stack || arg.stack || ""; }
    else if (typeof arg === "string") {
      if (!tag && /^\[[^\]]{1,80}\]/.test(arg.trim())) tag = arg.trim().slice(0, 120);
      else if (/\n\s+at /.test(arg)) stack = stack || arg; else parts.push(arg);
    } else if (arg && typeof arg === "object") { try { parts.push(JSON.stringify(arg)); } catch { parts.push(String(arg)); } }
    else if (arg !== undefined) parts.push(String(arg));
  }
  return { tag, message: parts.join(" ").trim() || tag || "error", stack };
}

function ownerRecipients() {
  return String(process.env.ERROR_ALERT_EMAILS || process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "")
    .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
}

async function alertOwner(row, isNew) {
  // Only production emails the owner; a developer's machine would otherwise mail real people about test errors.
  if (process.env.NODE_ENV !== "production" && process.env.ERROR_ALERTS !== "on") return;
  const now = Date.now();
  if (now - alertWindowStart > 3600000) { alertWindowStart = now; alertCount = 0; }
  if (alertCount >= MAX_ALERTS_PER_HOUR) return;
  const to = ownerRecipients(); if (!to.length) return;
  alertCount += 1;
  const [{ sendEmail }, { buildBrandedInfoEmail }, { db }] = await Promise.all([import("./email-delivery.js"), import("./email-branding.js"), import("./db.js")]);
  const message = buildBrandedInfoEmail({
    subject: `${isNew ? "New error" : "Error is back"} on Churpay: ${clip(row.tag || row.message, 70)}`,
    recipientName: "Churpay",
    headline: isNew ? "A new error" : "An error came back",
    intro: clip(row.message, 400),
    statusPill: row.status ? `HTTP ${row.status}` : String(row.source || "").toUpperCase(),
    details: [["Where", clip(row.tag || row.route || row.source, 160)], row.route ? ["Request", clip(row.route, 160)] : null, ["Seen", `${row.occurrences} time${row.occurrences === 1 ? "" : "s"}`], ["Part", row.source]].filter(Boolean),
    notes: ["Open errors are listed in the owner portal under Admin, Alerts. Mark one fixed there and you are told if it returns."],
    actionLabel: "Open the owner portal",
    actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/portal#admin/alerts`,
  });
  for (const address of to) await sendEmail({ to: address, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `app-error:${row.fingerprint}:${new Date().toISOString().slice(0, 13)}:${address}` });
  await db.none("update app_error_events set last_alerted_at = now() where id = $1", [row.id]);
}

export function recordError({ source: src = source, tag = "", message = "", stack = "", route = null, status = null, churchId = null } = {}) {
  if (recording || process.env.ERROR_TRACKING === "off") return;
  if (/^\[(error-tracking|email)\]/.test(tag)) return; // its own failures, and mail failures it would cause by alerting
  if (String(message).includes("[period-locked]")) return; // the books are closed: a refusal the church is told about, not a fault
  const now = Date.now();
  if (now - windowStart > 60000) { windowStart = now; windowCount = 0; }
  if ((windowCount += 1) > MAX_PER_MINUTE) return;
  const fingerprint = errorFingerprint({ source: src, tag, message });
  recording = true;
  (async () => {
    const { db } = await import("./db.js");
    const row = await db.oneOrNone(
      `insert into app_error_events (fingerprint, source, tag, message, stack, route, status, last_church_id)
       values ($1,$2,$3,$4,$5,$6,$7,$8)
       on conflict (fingerprint) do update set occurrences = app_error_events.occurrences + 1, last_seen_at = now(),
         message = excluded.message, stack = coalesce(nullif(excluded.stack,''), app_error_events.stack), route = coalesce(excluded.route, app_error_events.route),
         status = coalesce(excluded.status, app_error_events.status), last_church_id = coalesce(excluded.last_church_id, app_error_events.last_church_id)
       returning *, (xmax = 0) as inserted`,
      [fingerprint, clip(src, 40), clip(tag, 160) || null, clip(message, 1000) || "error", clip(stack, 4000) || null, clip(route, 300) || null, Number.isFinite(Number(status)) && status ? Number(status) : null, /^[0-9a-f-]{36}$/i.test(String(churchId || "")) ? churchId : null]
    );
    if (!row) return;
    const cameBack = !row.inserted && row.resolved_at;
    if (cameBack) await db.none("update app_error_events set resolved_at = null, resolved_by = null where id = $1", [row.id]);
    const quietFor = row.last_alerted_at ? Date.now() - new Date(row.last_alerted_at).getTime() : Infinity;
    if (row.inserted || cameBack || (!row.resolved_at && quietFor > REALERT_AFTER_MS && row.occurrences % 25 === 0)) await alertOwner(row, !!row.inserted);
  })().catch((err) => originalConsoleError("[error-tracking] could not record", err?.message || err)).finally(() => { recording = false; });
}

/** Express middleware: remembers the request so an error logged while handling it carries its route and church. */
export function errorTrackingMiddleware(req, res, next) {
  const ctx = { route: `${req.method} ${String(req.originalUrl || req.url || "").split("?")[0]}`, captured: false, req };
  res.on("finish", () => {
    if (res.statusCode >= 500 && !ctx.captured) recordError({ tag: `[http] ${ctx.route.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, ":id")}`, message: `Answered ${res.statusCode} without logging why`, route: ctx.route, status: res.statusCode, churchId: req.user?.church_id });
  });
  requestContext.run(ctx, next);
}

export function installErrorTracking({ source: src = "api" } = {}) {
  if (installed) return; installed = true; source = src;
  console.error = (...args) => {
    originalConsoleError(...args);
    try {
      const ctx = requestContext.getStore(); const d = describeConsoleError(args);
      if (ctx) ctx.captured = true;
      recordError({ ...d, route: ctx?.route || null, churchId: ctx?.req?.user?.church_id || null });
    } catch { /* never let logging break the caller */ }
  };
  process.on("unhandledRejection", (reason) => { try { recordError({ tag: "[process] unhandled rejection", message: reason?.message || String(reason), stack: reason?.stack || "" }); } catch { /* ignore */ } });
  process.on("uncaughtExceptionMonitor", (err) => { try { recordError({ tag: "[process] crash", message: err?.message || String(err), stack: err?.stack || "" }); } catch { /* ignore */ } });
}

// An error that has not happened for this long is taken as fixed (founder 2026-10-03: errors that were fixed never
// went away until someone pressed Mark fixed on each). If it happens again it reopens and the owner is emailed.
export const AUTO_RESOLVE_QUIET_DAYS = 3;

export async function listOpenAppErrors({ limit = 100 } = {}) {
  const { db } = await import("./db.js");
  await db.none(
    `update app_error_events set resolved_at = now(), resolved_by = $1
      where resolved_at is null and last_seen_at < now() - make_interval(days => $2)`,
    [`auto: quiet ${AUTO_RESOLVE_QUIET_DAYS} days`, AUTO_RESOLVE_QUIET_DAYS]
  ).catch((err) => originalConsoleError("[error-tracking] auto-resolve skipped", err?.message || err));
  return db.manyOrNone(
    `select e.id, e.source, e.tag, e.message, e.route, e.status, e.occurrences, e.first_seen_at as "firstSeenAt", e.last_seen_at as "lastSeenAt",
            c.name as "churchName", left(coalesce(e.stack,''), 1200) as stack
     from app_error_events e left join churches c on c.id = e.last_church_id
     where e.resolved_at is null order by e.last_seen_at desc limit $1`,
    [Math.min(Math.max(Math.trunc(Number(limit) || 100), 1), 300)]
  );
}

export async function resolveAppError({ id, resolvedBy = null } = {}) {
  const { db } = await import("./db.js");
  return db.oneOrNone("update app_error_events set resolved_at = now(), resolved_by = $2 where id = $1 and resolved_at is null returning id, tag, message, occurrences", [id, clip(resolvedBy, 160) || null]);
}
