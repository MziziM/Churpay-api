#!/usr/bin/env node
import crypto from "node:crypto";
import fs from "node:fs";
import dotenv from "dotenv";

dotenv.config({ path: process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env", quiet: true });
dotenv.config({ quiet: true });

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.RECEIPTS_STATEMENTS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.RECEIPTS_STATEMENTS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const CURRENT_YEAR = new Date().getUTCFullYear();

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

let adminRecentTransactions = [];
let memberTransactions = [];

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

async function requestText(path, { token = ADMIN_TOKEN, accept = "application/json" } = {}) {
  const headers = { accept };
  if (token) headers.authorization = `Bearer ${token}`;
  const response = await fetchWithTimeout(buildUrl(path), { headers });
  const text = await response.text();
  return { response, text };
}

async function requestBytes(path, { token = ADMIN_TOKEN, accept = "application/pdf" } = {}) {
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

function assertTransaction(row, label) {
  assertObject(row, `${label} transaction row was not an object`);
  assertString(row.id, `${label} transaction missing id`);
  assertString(row.reference, `${label} transaction missing reference`);
  assertString(row.status, `${label} transaction missing status`);
  for (const key of ["amount", "platformFeeAmount", "amountGross", "superadminCutAmount"]) {
    assertNumberLike(row[key], `${label} transaction ${key} was not numeric`);
  }
}

function findLedgerTransaction(rows) {
  return (rows || []).find((row) => isUuid(row?.id) && (!row?.paymentIntentId || row.id !== row.paymentIntentId)) || null;
}

function createReceiptToken(transactionId, memberId = "smoke") {
  const secret = normalize(process.env.RECEIPT_TOKEN_SECRET) || normalize(process.env.JWT_SECRET);
  if (!secret) return "";
  const payload = `${transactionId}:${memberId}:${Date.now()}`;
  const hmac = crypto.createHmac("sha256", secret).update(payload).digest("hex");
  return Buffer.from(`${payload}:${hmac}`).toString("base64url");
}

async function runJsonCheck({ name, path, token = ADMIN_TOKEN, expectedStatus = 200, optionalAdvanced = false, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const { response, text } = await requestText(resolvedPath, { token });
  if (optionalAdvanced && response.status === 403 && /ADVANCED_FINANCE_TIER_REQUIRED/.test(text)) {
    console.log(`[skip] ${name} HTTP 403: advanced finance is on Growth and Church+ plans`);
    return;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

async function runTextCheck({ name, path, token = ADMIN_TOKEN, expectedStatus = 200, accept, contentType, includes = [], assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const { response, text } = await requestText(resolvedPath, { token, accept });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  if (contentType) assertContentType(response, contentType, name);
  for (const fragment of includes) {
    if (!text.includes(fragment)) throw new Error(`${name} response missing ${JSON.stringify(fragment)}: ${compact(text)}`);
  }
  if (assert) assert({ response, text });
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

async function runOptionalPdfCheck({ name, path, token = ADMIN_TOKEN }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  if (!resolvedPath) {
    console.log(`[skip] ${name}: no matching production data`);
    return;
  }
  const { response, bytes } = await requestBytes(resolvedPath, { token });
  if (response.status !== 200) {
    const text = new TextDecoder().decode(bytes);
    throw new Error(`${name} returned HTTP ${response.status}, expected 200: ${compact(text)}`);
  }
  assertContentType(response, "application/pdf", name);
  if (bytes.length < 500) throw new Error(`${name} PDF was unexpectedly small (${bytes.length} bytes)`);
  console.log(`[pass] ${name} HTTP ${response.status} bytes=${bytes.length}`);
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:receipts-statements-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}

const adminChecks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    assert(json) {
      assertObject(json.profile, "auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super", "accountant", "finance"].includes(role)) {
        throw new Error(`auth/me returned non-finance role ${role || "(missing)"}`);
      }
      assertString(json.profile.churchId, "auth/me missing profile.churchId");
    },
  },
  {
    name: "admin recent transactions for receipts",
    path: "/api/admin/dashboard/transactions/recent?limit=20&allStatuses=1",
    assert(json) {
      assertArray(json.transactions, "admin recent transactions missing transactions array");
      assertMeta(json.meta, "admin recent transactions");
      json.transactions.slice(0, 3).forEach((row, index) => assertTransaction(row, `admin recent transactions[${index}]`));
      adminRecentTransactions = json.transactions;
    },
  },
  {
    name: "statements summary",
    path: "/api/admin/statements/summary?limit=25&allStatuses=1",
    assert(json) {
      assertObject(json.summary, "statements summary missing summary object");
      assertObject(json.breakdown, "statements summary missing breakdown object");
      assertArray(json.breakdown.byFund, "statements summary missing breakdown.byFund array");
      assertArray(json.breakdown.byMethod, "statements summary missing breakdown.byMethod array");
      for (const key of ["donationTotal", "feeTotal", "payfastFeeTotal", "netReceivedTotal", "totalCharged", "transactionCount"]) {
        assertNumberLike(json.summary[key], `statements summary ${key} was not numeric`);
      }
    },
  },
  {
    name: "annual finance summary",
    path: `/api/admin/reports/annual-summary?year=${CURRENT_YEAR}`,
    optionalAdvanced: true,
    assert(json) {
      if (Number(json.year) !== CURRENT_YEAR) throw new Error(`annual summary year was ${json.year}, expected ${CURRENT_YEAR}`);
      assertArray(json.months, "annual summary missing months array");
      if (json.months.length !== 12) throw new Error(`annual summary returned ${json.months.length} months, expected 12`);
      assertObject(json.summary, "annual summary missing summary object");
    },
  },
];

const textChecks = [
  {
    name: "dashboard transactions export csv",
    path: "/api/admin/dashboard/transactions/export?limit=10",
    accept: "text/csv",
    contentType: "text/csv",
    includes: ["id,reference,donationAmount,platformFeeAmount,payfastFeeAmount,netToChurchAmount,totalCharged,superadminCutAmount,channel,provider,status"],
  },
  {
    name: "statements export csv",
    path: "/api/admin/statements/export?limit=25&allStatuses=1",
    accept: "text/csv",
    contentType: "text/csv",
    includes: [
      "rowType,reference,status,provider,channel,grossGivingAmount,churpayPlatformFeeAmount,paystackFeeDeductedAmount,netToChurchAmount,memberPaidAmount",
      "DONATION_TOTAL,TOTAL",
      "EXPENSE_TOTAL",
      "NET_AFTER_EXPENSES",
    ],
  },
  {
    name: "statements print html",
    path: "/api/admin/statements/print?limit=25&allStatuses=1",
    accept: "text/html",
    contentType: "text/html",
    includes: ["<title>Statement · ", "Net to church"],
  },
];

let failed = false;
console.log(`[smoke:receipts-statements-read] base_url=${BASE_URL}`);

for (const check of adminChecks) {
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

const adminLedgerTransaction = findLedgerTransaction(adminRecentTransactions);
try {
  await runOptionalPdfCheck({
    name: "admin transaction receipt PDF",
    path: adminLedgerTransaction ? `/api/transactions/${encodeURIComponent(adminLedgerTransaction.id)}/receipt` : "",
  });
} catch (err) {
  failed = true;
  console.error(`[fail] admin transaction receipt PDF: ${err?.message || err}`);
}

try {
  await runJsonCheck({
    name: "tokenized receipt rejects invalid token",
    path: "/api/receipts/download?token=not-a-valid-receipt-token",
    token: "",
    expectedStatus: 401,
    assert(json) {
      assertString(json.error, "invalid token response missing error");
    },
  });
} catch (err) {
  failed = true;
  console.error(`[fail] tokenized receipt rejects invalid token: ${err?.message || err}`);
}

const receiptToken = adminLedgerTransaction ? createReceiptToken(adminLedgerTransaction.id, "smoke") : "";
try {
  await runOptionalPdfCheck({
    name: "tokenized receipt PDF",
    path: receiptToken ? `/api/receipts/download?token=${encodeURIComponent(receiptToken)}` : "",
    token: "",
  });
} catch (err) {
  failed = true;
  console.error(`[fail] tokenized receipt PDF: ${err?.message || err}`);
}

if (!MEMBER_TOKEN) {
  console.log("[skip] member receipt PDF: missing MEMBER_TOKEN");
} else {
  try {
    await runJsonCheck({
      name: "member giving history for receipt",
      path: "/api/churches/me/transactions?limit=10",
      token: MEMBER_TOKEN,
      assert(json) {
        assertArray(json.transactions, "member giving history missing transactions array");
        assertMeta(json.meta, "member giving history");
        json.transactions.slice(0, 3).forEach((row, index) => assertTransaction(row, `member giving history[${index}]`));
        memberTransactions = json.transactions;
      },
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] member giving history for receipt: ${err?.message || err}`);
  }

  const memberLedgerTransaction = findLedgerTransaction(memberTransactions);
  try {
    await runOptionalPdfCheck({
      name: "member transaction receipt PDF",
      path: memberLedgerTransaction ? `/api/transactions/${encodeURIComponent(memberLedgerTransaction.id)}/receipt` : "",
      token: MEMBER_TOKEN,
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] member transaction receipt PDF: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:receipts-statements-read] FAILED");
  process.exit(1);
}

console.log(
  `[smoke:receipts-statements-read] COMPLETE adminTransactions=${adminRecentTransactions.length} memberTransactions=${memberTransactions.length}`
);
