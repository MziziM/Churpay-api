#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(
  process.env.BASE_URL || process.env.PAYMENT_RELIABILITY_SMOKE_BASE_URL || "https://api.churpay.com"
);
const TIMEOUT_MS = parseInteger(process.env.PAYMENT_RELIABILITY_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_RELIABILITY = parseBool(process.env.PAYMENT_RELIABILITY_SMOKE_REQUIRE, false);
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

const ADMIN_TOKEN = readToken({
  envName: "ADMIN_TOKEN",
  fileEnvName: "ADMIN_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-admin-token", "/root/.admin_token"],
});
const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
});

function normalize(value) {
  return String(value || "").trim();
}

function normalizeBaseUrl(value) {
  const raw = normalize(value) || "https://api.churpay.com";
  return raw.replace(/\/+$/, "");
}

function parseInteger(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(parsed)));
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(normalize(value).toLowerCase());
}

function readToken({ envName, fileEnvName, defaultFiles }) {
  const direct = normalize(process.env[envName]);
  if (direct) return direct;

  const configuredFiles = normalize(process.env[fileEnvName])
    .split(":")
    .map(normalize)
    .filter(Boolean);
  const files = configuredFiles.length ? configuredFiles : defaultFiles;

  for (const file of files) {
    try {
      if (!fs.existsSync(file)) continue;
      const token = normalize(fs.readFileSync(file, "utf8")).split(/\s+/)[0] || "";
      if (token) return token;
    } catch {
      // Try the next configured token source.
    }
  }
  return "";
}

function compact(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .slice(0, 420);
}

function buildUrl(path) {
  return new URL(path, `${BASE_URL}/`).toString();
}

async function fetchWithTimeout(url, options = {}) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), TIMEOUT_MS);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timeout);
  }
}

async function requestText(path, { token, method = "GET", accept = "application/json", body } = {}) {
  const headers = { accept };
  if (token) headers.authorization = `Bearer ${token}`;
  if (body !== undefined) headers["content-type"] = "application/json";
  const response = await fetchWithTimeout(buildUrl(path), {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await response.text();
  return { response, text };
}

function parseJson(text, checkName) {
  try {
    return JSON.parse(text);
  } catch {
    throw new Error(`${checkName} did not return valid JSON: ${compact(text)}`);
  }
}

function assertObject(value, message) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(message);
}

function assertArray(value, message) {
  if (!Array.isArray(value)) throw new Error(message);
}

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertNumberLike(value, message) {
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function isReliabilityUnavailable(response) {
  if (REQUIRE_RELIABILITY) return false;
  return [402, 403, 503].includes(response.status);
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, optional = false, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, {
    token,
    method,
    body: resolvedBody,
  });

  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];
  if (!expectedStatuses.includes(response.status) && optional && isReliabilityUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text is fine for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "payment reliability unavailable")}`);
    return null;
  }

  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

function assertReliabilitySummaryShape(json, label) {
  if (json.ok !== true) throw new Error(`${label} ok was not true`);
  assertString(json.provider, `${label} missing provider`);
  assertString(json.severity, `${label} missing severity`);
  assertObject(json.webhookInbox, `${label} missing webhookInbox object`);
  assertObject(json.reconciliation, `${label} missing reconciliation object`);
  assertObject(json.alerts, `${label} missing alerts object`);
  assertObject(json.meta, `${label} missing meta object`);
}

function assertReliabilityListShape(json, label, listKey) {
  if (json.ok !== true) throw new Error(`${label} ok was not true`);
  assertString(json.provider, `${label} missing provider`);
  assertObject(json.summary, `${label} missing summary object`);
  assertArray(json[listKey], `${label} missing ${listKey} array`);
  assertObject(json.meta, `${label} missing meta object`);
  assertNumberLike(json.meta.returned, `${label} meta.returned was not numeric`);
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:payment-reliability-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:payment-reliability-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const checks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super", "finance", "accountant"].includes(role)) {
        throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      }
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "member blocked from payment alerts",
    path: "/api/admin/dashboard/payment-alerts",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member payment alerts denial missing error");
    },
  },
  {
    name: "dashboard payment alerts",
    path: "/api/admin/dashboard/payment-alerts?provider=paystack&includeGlobal=true",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("dashboard payment alerts ok was not true");
      if (typeof json.enabled !== "boolean") throw new Error("dashboard payment alerts enabled was not boolean");
      assertString(json.severity, "dashboard payment alerts missing severity");
      assertObject(json.summary, "dashboard payment alerts missing summary object");
      assertObject(json.summary.webhookInbox, "dashboard payment alerts missing webhookInbox summary");
      assertObject(json.summary.reconciliation, "dashboard payment alerts missing reconciliation summary");
      assertObject(json.summary.alerts, "dashboard payment alerts missing alerts summary");
      assertObject(json.meta, "dashboard payment alerts missing meta object");
    },
  },
  {
    name: "member blocked from reliability summary",
    path: "/api/admin/operations/reliability/summary",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member reliability summary denial missing error");
    },
  },
  {
    name: "reliability summary paystack",
    path: "/api/admin/operations/reliability/summary?provider=paystack&includeGlobal=true",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      assertReliabilitySummaryShape(json, "reliability summary paystack");
    },
  },
  {
    name: "reliability summary payfast",
    path: "/api/admin/operations/reliability/summary?provider=payfast&includeGlobal=false",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      assertReliabilitySummaryShape(json, "reliability summary payfast");
    },
  },
  {
    name: "webhook inbox list",
    path: "/api/admin/operations/reliability/webhook-inbox?provider=paystack&status=ALL&limit=5",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      assertReliabilityListShape(json, "webhook inbox list", "rows");
      assertString(json.status, "webhook inbox list missing status");
    },
  },
  {
    name: "webhook inbox rejects invalid status",
    path: "/api/admin/operations/reliability/webhook-inbox?status=BAD_STATUS",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook inbox invalid status guard missing error");
    },
  },
  {
    name: "webhook retry rejects invalid id",
    path: "/api/admin/operations/reliability/webhook-inbox/not-a-uuid/retry",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { provider: "paystack" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook retry invalid id guard missing error");
    },
  },
  {
    name: "webhook retry handles unknown id",
    path: `/api/admin/operations/reliability/webhook-inbox/${UNKNOWN_UUID}/retry`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: { provider: "paystack" },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook retry unknown id guard missing error");
    },
  },
  {
    name: "reconciliation incidents list",
    path: "/api/admin/operations/reliability/reconciliation-incidents?provider=paystack&status=ALL&severity=ALL&limit=5",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      assertReliabilityListShape(json, "reconciliation incidents list", "incidents");
      assertString(json.status, "reconciliation incidents list missing status");
      assertString(json.severity, "reconciliation incidents list missing severity");
    },
  },
  {
    name: "reconciliation incidents reject invalid status",
    path: "/api/admin/operations/reliability/reconciliation-incidents?status=BAD_STATUS",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "reconciliation invalid status guard missing error");
    },
  },
  {
    name: "reconciliation incidents reject invalid severity",
    path: "/api/admin/operations/reliability/reconciliation-incidents?severity=BAD_SEVERITY",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "reconciliation invalid severity guard missing error");
    },
  },
  {
    name: "reconciliation resolve rejects invalid id",
    path: "/api/admin/operations/reliability/reconciliation-incidents/not-a-uuid/resolve",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { status: "RESOLVED" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "reconciliation resolve invalid id guard missing error");
    },
  },
  {
    name: "reconciliation resolve rejects invalid status",
    path: `/api/admin/operations/reliability/reconciliation-incidents/${UNKNOWN_UUID}/resolve`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: { status: "OPEN" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "reconciliation resolve invalid status guard missing error");
    },
  },
  {
    name: "reconciliation resolve handles unknown id",
    path: `/api/admin/operations/reliability/reconciliation-incidents/${UNKNOWN_UUID}/resolve`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: { status: "RESOLVED" },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "reconciliation resolve unknown id guard missing error");
    },
  },
  {
    name: "webhook alerts list",
    path: "/api/admin/operations/reliability/alerts?provider=paystack&includeGlobal=true&status=ALL&severity=ALL&limit=5",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      assertReliabilityListShape(json, "webhook alerts list", "incidents");
      assertString(json.status, "webhook alerts list missing status");
      assertString(json.severity, "webhook alerts list missing severity");
    },
  },
  {
    name: "webhook alerts reject invalid status",
    path: "/api/admin/operations/reliability/alerts?status=BAD_STATUS",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook alerts invalid status guard missing error");
    },
  },
  {
    name: "webhook alerts reject invalid severity",
    path: "/api/admin/operations/reliability/alerts?severity=BAD_SEVERITY",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook alerts invalid severity guard missing error");
    },
  },
  {
    name: "webhook alert resolve rejects invalid id",
    path: "/api/admin/operations/reliability/alerts/not-a-uuid/resolve",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { provider: "paystack", status: "RESOLVED" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook alert resolve invalid id guard missing error");
    },
  },
  {
    name: "webhook alert resolve rejects invalid status",
    path: `/api/admin/operations/reliability/alerts/${UNKNOWN_UUID}/resolve`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: { provider: "paystack", status: "OPEN" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook alert resolve invalid status guard missing error");
    },
  },
  {
    name: "webhook alert resolve handles unknown id",
    path: `/api/admin/operations/reliability/alerts/${UNKNOWN_UUID}/resolve`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: { provider: "paystack", status: "RESOLVED" },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "webhook alert resolve unknown id guard missing error");
    },
  },
  {
    name: "notification reliability rejects invalid channel",
    path: "/api/admin/operations/reliability/notifications/summary?channel=EMAIL",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "notification reliability invalid channel guard missing error");
    },
  },
  {
    name: "notification outbox rejects invalid status",
    path: "/api/admin/operations/reliability/notifications/outbox?status=BAD_STATUS",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "notification outbox invalid status guard missing error");
    },
  },
  {
    name: "notification delivery rejects invalid status",
    path: "/api/admin/operations/reliability/notifications/delivery-events?status=BAD_STATUS",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "notification delivery invalid status guard missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:payment-reliability-guards-read] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:payment-reliability-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:payment-reliability-guards-read] COMPLETE");
