#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.RECURRING_SUBSCRIPTIONS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.RECURRING_SUBSCRIPTIONS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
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

let memberProfile = null;
let memberFunds = [];
let recurringGivings = [];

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
    .slice(0, 320);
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

async function requestBytes(path, { token, accept = "application/pdf" } = {}) {
  const headers = { accept };
  if (token) headers.authorization = `Bearer ${token}`;
  const response = await fetchWithTimeout(buildUrl(path), { headers });
  const bytes = new Uint8Array(await response.arrayBuffer());
  return { response, bytes };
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

function assertBoolean(value, message) {
  if (typeof value !== "boolean") throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function isUuid(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(normalize(value));
}

function assertMeta(meta, label) {
  assertObject(meta, `${label} missing meta object`);
  for (const key of ["limit", "offset", "count", "returned"]) {
    assertNumberLike(meta[key], `${label} meta.${key} was not numeric`);
  }
}

function assertFund(row, label) {
  assertObject(row, `${label} fund row was not an object`);
  assertString(row.id, `${label} fund missing id`);
  assertString(row.code, `${label} fund missing code`);
  assertString(row.name, `${label} fund missing name`);
  if (typeof row.active !== "boolean") throw new Error(`${label} fund active was not boolean`);
}

function assertRecurringGiving(row, label) {
  assertObject(row, `${label} recurring row was not an object`);
  assertString(row.id, `${label} recurring row missing id`);
  assertString(row.status, `${label} recurring row missing status`);
  assertString(row.frequency, `${label} recurring row missing frequency`);
  assertString(row.fundId, `${label} recurring row missing fundId`);
  assertString(row.fundName, `${label} recurring row missing fundName`);
  for (const key of ["donationAmount", "platformFeeAmount", "grossAmount"]) {
    assertNumberLike(row[key], `${label} recurring row ${key} was not numeric`);
  }
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const { response, text } = await requestText(resolvedPath, { token, method, body });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

async function runOptionalInvoiceCheck({ name, path, token }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  if (!resolvedPath) {
    console.log(`[skip] ${name}: no matching production data`);
    return;
  }
  const { response, bytes } = await requestBytes(resolvedPath, { token });
  if (response.status === 404) {
    console.log(`[skip] ${name} HTTP 404: no transaction for this recurring subscription`);
    return;
  }
  if (response.status !== 200) {
    const text = new TextDecoder().decode(bytes);
    throw new Error(`${name} returned HTTP ${response.status}, expected 200 or 404: ${compact(text)}`);
  }
  assertContentType(response, "application/pdf", name);
  if (bytes.length < 500) throw new Error(`${name} PDF was unexpectedly small (${bytes.length} bytes)`);
  console.log(`[pass] ${name} HTTP ${response.status} bytes=${bytes.length}`);
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:recurring-subscriptions-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:recurring-subscriptions-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const adminChecks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super", "accountant", "finance"].includes(role)) {
        throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      }
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "admin paystack capability status",
    path: "/api/churches/paystack/status",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.capabilities, "paystack status missing capabilities object");
      assertObject(json.paymentMethods, "paystack status missing paymentMethods object");
      assertBoolean(json.capabilities.savedCards, "paystack status capabilities.savedCards was not boolean");
      assertBoolean(json.capabilities.recurringGiving, "paystack status capabilities.recurringGiving was not boolean");
      assertBoolean(json.paymentMethods.card, "paystack status paymentMethods.card was not boolean");
    },
  },
  {
    name: "admin church operations subscription",
    path: "/api/admin/church-operations/subscription",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("subscription response ok was not true");
      assertString(json.churchId, "subscription response missing churchId");
      assertBoolean(json.hasAccess, "subscription hasAccess was not boolean");
      assertString(json.nextAction, "subscription missing nextAction");
      assertObject(json.subscription, "subscription missing subscription object");
      assertString(json.subscription.status, "subscription object missing status");
    },
  },
];

const memberChecks = [
  {
    name: "member auth/me",
    path: "/api/auth/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.profile, "member auth/me missing profile object");
      assertString(json.profile.id, "member auth/me missing profile.id");
      assertString(json.profile.churchId, "member auth/me missing profile.churchId");
      memberProfile = json.profile;
    },
  },
  {
    name: "member funds for recurring validation",
    path: "/api/funds",
    token: MEMBER_TOKEN,
    assert(json) {
      assertArray(json.funds, "member funds missing funds array");
      if (!json.funds.length) throw new Error("member funds returned no funds");
      json.funds.slice(0, 3).forEach((fund, index) => assertFund(fund, `member funds[${index}]`));
      memberFunds = json.funds;
    },
  },
  {
    name: "member recurring givings list",
    path: "/api/recurring-givings?limit=20",
    token: MEMBER_TOKEN,
    assert(json) {
      assertArray(json.recurringGivings, "recurring givings missing recurringGivings array");
      assertMeta(json.meta, "recurring givings");
      json.recurringGivings.slice(0, 3).forEach((row, index) => assertRecurringGiving(row, `recurring givings[${index}]`));
      recurringGivings = json.recurringGivings;
    },
  },
];

let failed = false;
console.log(`[smoke:recurring-subscriptions-read] base_url=${BASE_URL}`);

for (const check of adminChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

for (const check of memberChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

const activeFund = memberFunds.find((fund) => fund?.active && isUuid(fund?.id)) || memberFunds.find((fund) => isUuid(fund?.id));

const guardChecks = [
  {
    name: "payment intent rejects conflicting saved-card flags",
    path: "/api/payment-intents",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 10, saveCard: true, useSavedCard: true },
    assert(json) {
      assertString(json.error, "conflicting saved-card response missing error");
    },
  },
  {
    name: "recurring create rejects missing fund",
    path: "/api/recurring-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 10, frequency: "monthly" },
    assert(json) {
      assertString(json.error, "missing fund response missing error");
    },
  },
  {
    name: "recurring create rejects invalid frequency",
    path: "/api/recurring-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: () => ({ fundId: activeFund?.id || UNKNOWN_UUID, amount: 10, frequency: "every-minute" }),
    assert(json) {
      assertString(json.error, "invalid frequency response missing error");
    },
  },
  {
    name: "recurring cancel rejects invalid id",
    path: "/api/recurring-givings/not-a-uuid/cancel",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    assert(json) {
      assertString(json.error, "invalid cancel id response missing error");
    },
  },
  {
    name: "recurring cancel handles unknown id",
    path: `/api/recurring-givings/${UNKNOWN_UUID}/cancel`,
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: {},
    assert(json) {
      assertString(json.error, "unknown cancel id response missing error");
    },
  },
  {
    name: "subscription invoice rejects invalid id",
    path: "/api/subscriptions/not-a-uuid/invoice",
    token: MEMBER_TOKEN,
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "invalid invoice id response missing error");
    },
  },
  {
    name: "subscription invoice handles unknown id",
    path: `/api/subscriptions/${UNKNOWN_UUID}/invoice`,
    token: MEMBER_TOKEN,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "unknown invoice id response missing error");
    },
  },
];

for (const check of guardChecks) {
  try {
    const body = typeof check.body === "function" ? check.body() : check.body;
    await runJsonCheck({ ...check, body });
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

const invoiceRow = recurringGivings.find((row) => isUuid(row?.id));
try {
  await runOptionalInvoiceCheck({
    name: "member recurring invoice PDF",
    path: invoiceRow ? `/api/subscriptions/${encodeURIComponent(invoiceRow.id)}/invoice` : "",
    token: MEMBER_TOKEN,
  });
} catch (err) {
  failed = true;
  console.error(`[fail] member recurring invoice PDF: ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:recurring-subscriptions-read] FAILED");
  process.exit(1);
}

console.log(
  `[smoke:recurring-subscriptions-read] COMPLETE church=${normalize(memberProfile?.churchId)} funds=${memberFunds.length} recurring=${recurringGivings.length}`
);
