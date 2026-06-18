#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.MEMBER_FINANCE_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.MEMBER_FINANCE_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });

const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
});

let memberProfile = null;
let memberFunds = [];
let memberTransactions = [];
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

async function requestText(path, { accept = "application/json" } = {}) {
  const response = await fetchWithTimeout(buildUrl(path), {
    headers: {
      accept,
      authorization: `Bearer ${MEMBER_TOKEN}`,
    },
  });
  const text = await response.text();
  return { response, text };
}

async function requestBytes(path, { accept = "application/pdf" } = {}) {
  const response = await fetchWithTimeout(buildUrl(path), {
    headers: {
      accept,
      authorization: `Bearer ${MEMBER_TOKEN}`,
    },
  });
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

function assertNumberLike(value, message) {
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(message);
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

function assertTransaction(row, label) {
  assertObject(row, `${label} transaction row was not an object`);
  assertString(row.id, `${label} transaction missing id`);
  assertString(row.reference, `${label} transaction missing reference`);
  assertString(row.status, `${label} transaction missing status`);
  assertString(row.fundId, `${label} transaction missing fundId`);
  assertString(row.fundName, `${label} transaction missing fundName`);
  assertString(row.churchId, `${label} transaction missing churchId`);
  assertString(row.churchName, `${label} transaction missing churchName`);
  for (const key of ["amount", "platformFeeAmount", "amountGross", "superadminCutAmount"]) {
    assertNumberLike(row[key], `${label} transaction ${key} was not numeric`);
  }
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

async function runJsonCheck({ name, path, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const { response, text } = await requestText(resolvedPath);
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

async function runOptionalJsonCheck({ name, path, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  if (!resolvedPath) {
    console.log(`[skip] ${name}: no matching production data`);
    return;
  }
  await runJsonCheck({ name, path: resolvedPath, expectedStatus, assert });
}

async function runOptionalPdfCheck({ name, path, allowMissing = false }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  if (!resolvedPath) {
    console.log(`[skip] ${name}: no matching production data`);
    return;
  }
  const { response, bytes } = await requestBytes(resolvedPath);
  if (allowMissing && response.status === 404) {
    console.log(`[skip] ${name} HTTP 404: no matching production document`);
    return;
  }
  if (response.status !== 200) {
    const text = new TextDecoder().decode(bytes);
    throw new Error(`${name} returned HTTP ${response.status}, expected 200: ${compact(text)}`);
  }
  assertContentType(response, "application/pdf", name);
  if (bytes.length < 500) throw new Error(`${name} PDF was unexpectedly small (${bytes.length} bytes)`);
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

if (!MEMBER_TOKEN) {
  console.error("[smoke:member-finance-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const checks = [
  {
    name: "member auth/me finance token",
    path: "/api/auth/me",
    assert(json) {
      assertObject(json.profile, "auth/me missing profile object");
      assertString(json.profile.id, "auth/me missing profile.id");
      assertString(json.profile.churchId, "auth/me missing profile.churchId");
      memberProfile = json.profile;
    },
  },
  {
    name: "member funds",
    path: "/api/funds",
    assert(json) {
      assertArray(json.funds, "member funds missing funds array");
      if (!json.funds.length) throw new Error("member funds returned no funds");
      json.funds.slice(0, 3).forEach((fund, index) => assertFund(fund, `member funds[${index}]`));
      memberFunds = json.funds;
    },
  },
  {
    name: "member explicit church funds",
    path: () => `/api/churches/${encodeURIComponent(memberProfile.churchId)}/funds`,
    assert(json) {
      assertArray(json.funds, "member explicit church funds missing funds array");
      if (!json.funds.length) throw new Error("member explicit church funds returned no funds");
      json.funds.slice(0, 3).forEach((fund, index) => assertFund(fund, `member explicit church funds[${index}]`));
    },
  },
  {
    name: "member giving history",
    path: "/api/churches/me/transactions?limit=10",
    assert(json) {
      assertArray(json.transactions, "member giving history missing transactions array");
      assertMeta(json.meta, "member giving history");
      json.transactions.slice(0, 3).forEach((row, index) => assertTransaction(row, `member giving history[${index}]`));
      memberTransactions = json.transactions;
    },
  },
  {
    name: "member paid giving history filter",
    path: "/api/churches/me/transactions?limit=5&status=PAID",
    assert(json) {
      assertArray(json.transactions, "member paid giving history missing transactions array");
      assertMeta(json.meta, "member paid giving history");
      json.transactions.slice(0, 3).forEach((row, index) => assertTransaction(row, `member paid giving history[${index}]`));
    },
  },
  {
    name: "member recurring givings",
    path: "/api/recurring-givings?limit=10",
    assert(json) {
      assertArray(json.recurringGivings, "member recurring givings missing recurringGivings array");
      assertMeta(json.meta, "member recurring givings");
      json.recurringGivings.slice(0, 3).forEach((row, index) => assertRecurringGiving(row, `member recurring givings[${index}]`));
      recurringGivings = json.recurringGivings;
    },
  },
  {
    name: "member blocked from admin finance",
    path: "/api/admin/dashboard/totals",
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member admin finance denial missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:member-finance-read] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

const paymentIntentRow = memberTransactions.find((row) => isUuid(row?.paymentIntentId));
try {
  await runOptionalJsonCheck({
    name: "member payment intent detail",
    path: paymentIntentRow ? `/api/payment-intents/${encodeURIComponent(paymentIntentRow.paymentIntentId)}` : "",
    assert(json) {
      assertObject(json, "member payment intent detail missing object");
      assertString(json.id, "member payment intent detail missing id");
      assertString(json.status, "member payment intent detail missing status");
      if (json.church?.id) assertString(json.church.name, "member payment intent detail missing church.name");
      if (json.fund?.id) assertString(json.fund.name, "member payment intent detail missing fund.name");
    },
  });
} catch (err) {
  failed = true;
  console.error(`[fail] member payment intent detail: ${err?.message || err}`);
}

const ledgerTransactionRow = memberTransactions.find((row) => isUuid(row?.id) && isUuid(row?.paymentIntentId) && row.id !== row.paymentIntentId);
try {
  await runOptionalPdfCheck({
    name: "member transaction receipt PDF",
    path: ledgerTransactionRow ? `/api/transactions/${encodeURIComponent(ledgerTransactionRow.id)}/receipt` : "",
  });
} catch (err) {
  failed = true;
  console.error(`[fail] member transaction receipt PDF: ${err?.message || err}`);
}

const recurringInvoiceRow = recurringGivings.find((row) => isUuid(row?.id));
try {
  await runOptionalPdfCheck({
    name: "member recurring invoice PDF",
    path: recurringInvoiceRow ? `/api/subscriptions/${encodeURIComponent(recurringInvoiceRow.id)}/invoice` : "",
    allowMissing: true,
  });
} catch (err) {
  failed = true;
  console.error(`[fail] member recurring invoice PDF: ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:member-finance-read] FAILED");
  process.exit(1);
}

console.log(
  `[smoke:member-finance-read] COMPLETE funds=${memberFunds.length} transactions=${memberTransactions.length} recurring=${recurringGivings.length}`
);
