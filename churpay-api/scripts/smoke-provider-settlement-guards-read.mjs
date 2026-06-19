#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PROVIDER_SETTLEMENT_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PROVIDER_SETTLEMENT_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_BANK_LIST = parseBool(process.env.PROVIDER_SETTLEMENT_SMOKE_REQUIRE_BANK_LIST, false);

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

function assertBoolean(value, message) {
  if (typeof value !== "boolean") throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function isBankListUnavailable(response) {
  if (REQUIRE_BANK_LIST) return false;
  return [401, 403, 422, 429, 500, 502, 503].includes(response.status);
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, optionalBankList = false, assert }) {
  const { response, text } = await requestText(path, { token, method, body });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];

  if (!expectedStatuses.includes(response.status) && optionalBankList && isBankListUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text is fine for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "bank list unavailable")}`);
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

if (!ADMIN_TOKEN) {
  console.error("[smoke:provider-settlement-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:provider-settlement-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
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
    name: "payfast status retired for member",
    path: "/api/churches/payfast/status",
    token: MEMBER_TOKEN,
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "payfast status retired response missing error");
      if (normalize(json.code) !== "PAYMENT_PROVIDER_RETIRED") throw new Error("payfast status retired response missing code");
    },
  },
  {
    name: "payfast status retired for admin",
    path: "/api/churches/payfast/status",
    token: ADMIN_TOKEN,
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "payfast status retired response missing error");
      if (normalize(json.code) !== "PAYMENT_PROVIDER_RETIRED") throw new Error("payfast status retired response missing code");
    },
  },
  {
    name: "payfast connect retired for member",
    path: "/api/churches/payfast/connect",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "payfast connect retired response missing error");
      if (normalize(json.code) !== "PAYMENT_PROVIDER_RETIRED") throw new Error("payfast connect retired response missing code");
    },
  },
  {
    name: "payfast connect retired for admin",
    path: "/api/churches/payfast/connect",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "payfast connect retired response missing error");
      if (normalize(json.code) !== "PAYMENT_PROVIDER_RETIRED") throw new Error("payfast connect retired response missing code");
    },
  },
  {
    name: "member blocked from paystack status",
    path: "/api/churches/paystack/status",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member paystack status denial missing error");
    },
  },
  {
    name: "admin paystack status",
    path: "/api/churches/paystack/status",
    token: ADMIN_TOKEN,
    assert(json) {
      assertBoolean(json.enabled, "paystack status enabled was not boolean");
      assertBoolean(json.secretConfigured, "paystack status secretConfigured was not boolean");
      assertBoolean(json.publicKeyConfigured, "paystack status publicKeyConfigured was not boolean");
      assertBoolean(json.connected, "paystack status connected was not boolean");
      assertArray(json.checkoutChannels, "paystack status checkoutChannels missing array");
      assertObject(json.paymentMethods, "paystack status missing paymentMethods object");
      assertObject(json.capabilities, "paystack status missing capabilities object");
      assertObject(json.capabilityNotes, "paystack status missing capabilityNotes object");
      assertBoolean(json.capabilities.churchSubaccounts, "paystack status capabilities.churchSubaccounts was not boolean");
      assertBoolean(json.capabilities.transfers, "paystack status capabilities.transfers was not boolean");
    },
  },
  {
    name: "member blocked from paystack banks",
    path: "/api/churches/paystack/banks?country=south%20africa",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member paystack banks denial missing error");
    },
  },
  {
    name: "admin paystack banks",
    path: "/api/churches/paystack/banks?country=south%20africa",
    token: ADMIN_TOKEN,
    optionalBankList: true,
    assert(json) {
      if (json.ok !== true) throw new Error("admin paystack banks ok was not true");
      assertArray(json.banks, "admin paystack banks missing banks array");
    },
  },
  {
    name: "public settlement banks",
    path: "/api/public/settlement-banks?country=south%20africa&perPage=5",
    optionalBankList: true,
    assert(json) {
      if (json.ok !== true) throw new Error("public settlement banks ok was not true");
      assertArray(json.banks, "public settlement banks missing banks array");
    },
  },
  {
    name: "member blocked from paystack account resolve",
    path: "/api/churches/paystack/resolve-account",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member paystack resolve denial missing error");
    },
  },
  {
    name: "paystack account resolve rejects missing account number",
    path: "/api/churches/paystack/resolve-account",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "paystack resolve missing account number guard missing error");
    },
  },
  {
    name: "paystack account resolve rejects missing bank code",
    path: "/api/churches/paystack/resolve-account",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { accountNumber: "1234567890" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "paystack resolve missing bank code guard missing error");
    },
  },
  {
    name: "member blocked from paystack connect",
    path: "/api/churches/paystack/connect",
    token: MEMBER_TOKEN,
    method: "POST",
    body: { settlementBank: "SMOKE", accountNumber: "1234567890", accountName: "Smoke Person" },
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member paystack connect denial missing error");
    },
  },
  {
    name: "paystack connect rejects mismatched settlement account",
    path: "/api/churches/paystack/connect",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      settlementBank: "SMOKE",
      accountNumber: "1234567890",
      accountName: "Personal Smoke Account",
      businessName: "Smoke Test",
    },
    expectedStatus: [409, 400],
    assert(json) {
      assertString(json.error, "paystack connect mismatch guard missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:provider-settlement-guards-read] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:provider-settlement-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:provider-settlement-guards-read] COMPLETE");
