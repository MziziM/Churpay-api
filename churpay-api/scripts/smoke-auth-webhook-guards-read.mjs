#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.AUTH_WEBHOOK_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.AUTH_WEBHOOK_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_EMAIL = normalize(process.env.AUTH_WEBHOOK_GUARDS_SMOKE_UNKNOWN_EMAIL || "smoke-no-account@example.invalid");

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

async function requestText(path, { method = "GET", accept = "application/json", headers = {}, body, rawBody } = {}) {
  const resolvedHeaders = { accept, ...headers };
  let requestBody = rawBody;
  if (body !== undefined) {
    resolvedHeaders["content-type"] = resolvedHeaders["content-type"] || "application/json";
    requestBody = JSON.stringify(body);
  }
  const response = await fetchWithTimeout(buildUrl(path), {
    method,
    headers: resolvedHeaders,
    body: requestBody,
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

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

async function runJsonCheck({ name, path, method = "GET", body, expectedStatus = 200, assert }) {
  const { response, text } = await requestText(path, { method, body });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];
  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json, response);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

async function runTextCheck({ name, path, method = "GET", headers, rawBody, expectedStatus = 200, includes = [], assert }) {
  const { response, text } = await requestText(path, { method, accept: "*/*", headers, rawBody });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];
  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  for (const fragment of includes) {
    if (!text.toLowerCase().includes(String(fragment).toLowerCase())) {
      throw new Error(`${name} response missing ${JSON.stringify(fragment)}: ${compact(text)}`);
    }
  }
  if (assert) assert({ response, text });
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

const jsonChecks = [
  {
    name: "login rejects empty body",
    path: "/api/auth/login",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "login empty body missing error");
    },
  },
  {
    name: "login rejects missing password",
    path: "/api/auth/login",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "login missing password missing error");
    },
  },
  {
    name: "member login rejects empty body",
    path: "/api/auth/login/member",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "member login empty body missing error");
    },
  },
  {
    name: "admin login rejects missing password",
    path: "/api/auth/login/admin",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "admin login missing password missing error");
    },
  },
  {
    name: "super login rejects empty body",
    path: "/api/auth/login/super",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "super login empty body missing error");
    },
  },
  {
    name: "admin 2fa verify rejects empty body",
    path: "/api/auth/login/admin/verify-2fa",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "admin 2fa verify empty body missing error");
      assertString(json.code, "admin 2fa verify empty body missing code");
    },
  },
  {
    name: "admin 2fa verify rejects missing code",
    path: "/api/auth/login/admin/verify-2fa",
    method: "POST",
    body: { challengeId: "00000000-0000-4000-8000-000000000000" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "admin 2fa verify missing code missing error");
      assertString(json.code, "admin 2fa verify missing code missing code");
    },
  },
  {
    name: "admin 2fa verify rejects malformed challenge",
    path: "/api/auth/login/admin/verify-2fa",
    method: "POST",
    body: { challengeId: "not-a-uuid", code: "123456" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "admin 2fa verify malformed challenge missing error");
      assertString(json.code, "admin 2fa verify malformed challenge missing code");
    },
  },
  {
    name: "admin 2fa resend rejects empty body",
    path: "/api/auth/login/admin/resend-2fa",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "admin 2fa resend empty body missing error");
      assertString(json.code, "admin 2fa resend empty body missing code");
    },
  },
  {
    name: "super 2fa verify rejects empty body",
    path: "/api/auth/login/super/verify-2fa",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "super 2fa verify empty body missing error");
      assertString(json.code, "super 2fa verify empty body missing code");
    },
  },
  {
    name: "super 2fa resend rejects empty body",
    path: "/api/auth/login/super/resend-2fa",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "super 2fa resend empty body missing error");
      assertString(json.code, "super 2fa resend empty body missing code");
    },
  },
  {
    name: "verify email rejects empty body",
    path: "/api/auth/verify-email",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "verify email empty body missing error");
    },
  },
  {
    name: "verify email rejects missing code",
    path: "/api/auth/verify-email",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "verify email missing code missing error");
    },
  },
  {
    name: "verify email get rejects empty query",
    path: "/api/auth/verify-email",
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "verify email get empty query missing error");
    },
  },
  {
    name: "verify email get rejects missing code",
    path: `/api/auth/verify-email?identifier=${encodeURIComponent(UNKNOWN_EMAIL)}`,
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "verify email get missing code missing error");
    },
  },
  {
    name: "resend verification rejects empty body",
    path: "/api/auth/resend-verification",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "resend verification empty body missing error");
    },
  },
  {
    name: "resend verification handles unknown account",
    path: "/api/auth/resend-verification",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL },
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "resend verification unknown account missing error");
    },
  },
  {
    name: "password reset request rejects empty body",
    path: "/api/auth/password-reset/request",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "password reset request empty body missing error");
    },
  },
  {
    name: "password reset request unknown account avoids enumeration",
    path: "/api/auth/password-reset/request",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL },
    expectedStatus: 200,
    assert(json) {
      if (json.ok !== true) throw new Error("password reset request unknown account ok was not true");
    },
  },
  {
    name: "password reset confirm rejects empty body",
    path: "/api/auth/password-reset/confirm",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "password reset confirm empty body missing error");
    },
  },
  {
    name: "password reset confirm rejects missing code",
    path: "/api/auth/password-reset/confirm",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL, newPassword: "Valid123", newPasswordConfirm: "Valid123" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "password reset confirm missing code missing error");
    },
  },
  {
    name: "password reset confirm rejects short password",
    path: "/api/auth/password-reset/confirm",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL, code: "123456", newPassword: "12345", newPasswordConfirm: "12345" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "password reset confirm short password missing error");
    },
  },
  {
    name: "password reset confirm rejects mismatched password",
    path: "/api/auth/password-reset/confirm",
    method: "POST",
    body: { identifier: UNKNOWN_EMAIL, code: "123456", newPassword: "Valid123", newPasswordConfirm: "Different123" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "password reset confirm mismatch missing error");
    },
  },
];

const textChecks = [
  {
    name: "webhook build",
    path: "/webhooks/build",
    expectedStatus: 200,
    assert({ text }) {
      const json = parseJson(text, "webhook build");
      if (json.ok !== true) throw new Error("webhook build ok was not true");
      assertString(json.build, "webhook build missing build");
    },
  },
  {
    name: "paystack webhook health",
    path: "/webhooks/paystack",
    expectedStatus: 200,
    assert({ text }) {
      const json = parseJson(text, "paystack webhook health");
      if (json.ok !== true) throw new Error("paystack webhook health ok was not true");
      assertString(json.route, "paystack webhook health missing route");
    },
  },
  {
    name: "paystack webhook rejects missing signature",
    path: "/webhooks/paystack",
    method: "POST",
    headers: { "content-type": "application/json" },
    rawBody: "{}",
    expectedStatus: 400,
    includes: ["missing signature"],
  },
  {
    name: "twilio webhook rejects unsigned or malformed body",
    path: "/webhooks/twilio/messages",
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    rawBody: "",
    expectedStatus: [400, 403],
  },
  {
    name: "retired payfast webhook get",
    path: "/webhooks/payfast/itn",
    expectedStatus: 410,
    includes: ["retired"],
  },
  {
    name: "retired payfast webhook post",
    path: "/webhooks/payfast/itn",
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    rawBody: "m_payment_id=smoke",
    expectedStatus: 410,
    includes: ["retired"],
  },
  {
    name: "retired payfast subscription post",
    path: "/webhooks/payfast/subscription",
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    rawBody: "subscription_id=smoke",
    expectedStatus: 410,
    includes: ["retired"],
  },
];

let failed = false;
console.log(`[smoke:auth-webhook-guards-read] base_url=${BASE_URL}`);
for (const check of jsonChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}
for (const check of textChecks) {
  try {
    await runTextCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:auth-webhook-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:auth-webhook-guards-read] COMPLETE");
