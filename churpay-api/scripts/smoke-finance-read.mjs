#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.FINANCE_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.FINANCE_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_ADVANCED = parseBool(process.env.FINANCE_SMOKE_REQUIRE_ADVANCED, false);
const CURRENT_YEAR = new Date().getUTCFullYear();

const ADMIN_TOKEN = readToken({
  envName: "ADMIN_TOKEN",
  fileEnvName: "ADMIN_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-admin-token", "/root/.admin_token"],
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

async function request(path, { accept = "application/json" } = {}) {
  const response = await fetchWithTimeout(buildUrl(path), {
    headers: {
      accept,
      authorization: `Bearer ${ADMIN_TOKEN}`,
    },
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

async function runJsonCheck({ name, path, expectedStatus = 200, optionalAdvanced = false, assert }) {
  const { response, text } = await request(path);
  if (optionalAdvanced && !REQUIRE_ADVANCED && [403, 404, 503].includes(response.status)) {
    const json = text ? parseJson(text, name) : {};
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(json?.code || json?.error || "advanced finance unavailable")}`);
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

async function runTextCheck({ name, path, expectedStatus = 200, accept, contentType, includes = [], optionalAdvanced = false, assert }) {
  const { response, text } = await request(path, { accept });
  if (optionalAdvanced && !REQUIRE_ADVANCED && [403, 404, 503].includes(response.status)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text fallback is fine for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "advanced finance unavailable")}`);
    return;
  }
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

if (!ADMIN_TOKEN) {
  console.error("[smoke:finance-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}

const jsonChecks = [
  {
    name: "admin auth/me finance token",
    path: "/api/auth/me",
    assert(json) {
      const role = normalize(json?.profile?.role).toLowerCase();
      if (!["admin", "super", "accountant", "finance"].includes(role)) {
        throw new Error(`auth/me returned non-finance role ${role || "(missing)"}`);
      }
      if (!json?.profile?.churchId) throw new Error("auth/me missing profile.churchId");
    },
  },
  {
    name: "dashboard totals",
    path: "/api/admin/dashboard/totals",
    assert(json) {
      assertObject(json, "dashboard totals missing response object");
      assertArray(json.totals, "dashboard totals missing totals array");
      assertNumberLike(json.grandTotal, "dashboard totals grandTotal was not numeric");
      assertObject(json.summary, "dashboard totals missing summary object");
      assertNumberLike(json.summary.allTimeTotal, "dashboard totals summary.allTimeTotal was not numeric");
      assertNumberLike(json.summary.currentMonthTotal, "dashboard totals summary.currentMonthTotal was not numeric");
    },
  },
  {
    name: "dashboard transactions recent",
    path: "/api/admin/dashboard/transactions/recent?limit=5",
    assert(json) {
      assertArray(json.transactions, "dashboard transactions missing transactions array");
      assertObject(json.meta, "dashboard transactions missing meta object");
      assertNumberLike(json.meta.returned, "dashboard transactions meta.returned was not numeric");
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
        if (!Object.prototype.hasOwnProperty.call(json.summary, key)) throw new Error(`statements summary missing ${key}`);
        assertNumberLike(json.summary[key], `statements summary ${key} was not numeric`);
      }
    },
  },
  {
    name: "payouts list",
    path: "/api/admin/payouts?limit=5",
    assert(json) {
      assertArray(json.payouts, "payouts list missing payouts array");
      assertObject(json.summary, "payouts list missing summary object");
      assertObject(json.meta, "payouts list missing meta object");
      assertNumberLike(json.meta.returned, "payouts list meta.returned was not numeric");
    },
  },
  {
    name: "payouts next estimate",
    path: "/api/admin/payouts/next-estimate",
    assert(json) {
      assertNumberLike(json.estimateZar, "payouts next estimate missing numeric estimateZar");
      assertNumberLike(json.transactionCount, "payouts next estimate missing numeric transactionCount");
      assertObject(json.pendingSummary, "payouts next estimate missing pendingSummary object");
    },
  },
  {
    name: "annual finance summary",
    path: `/api/admin/reports/annual-summary?year=${CURRENT_YEAR}`,
    optionalAdvanced: true,
    assert(json) {
      if (Number(json.year) !== CURRENT_YEAR) throw new Error(`annual finance summary year was ${json.year}, expected ${CURRENT_YEAR}`);
      assertArray(json.months, "annual finance summary missing months array");
      if (json.months.length !== 12) throw new Error(`annual finance summary returned ${json.months.length} months, expected 12`);
      assertObject(json.summary, "annual finance summary missing summary object");
      for (const key of ["income", "expenses", "net", "incomeCount", "expenseCount"]) {
        assertNumberLike(json.summary[key], `annual finance summary ${key} was not numeric`);
      }
    },
  },
  {
    name: "cash givings",
    path: "/api/admin/cash-givings?limit=5",
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.givings || json.cashGivings || json.items, "cash givings missing list array");
      assertObject(json.meta, "cash givings missing meta object");
    },
  },
];

const textChecks = [
  {
    name: "dashboard transactions export",
    path: "/api/admin/dashboard/transactions/export?limit=5",
    accept: "text/csv",
    contentType: "text/csv",
    includes: ["id,reference,donationAmount,platformFeeAmount,payfastFeeAmount,netToChurchAmount,totalCharged,superadminCutAmount,channel,provider,status"],
  },
  {
    name: "statements export",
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
    name: "statements print",
    path: "/api/admin/statements/print?limit=25&allStatuses=1",
    accept: "text/html",
    contentType: "text/html",
    includes: ["<title>Statement · ", "Net to church"],
  },
];

let failed = false;
console.log(`[smoke:finance-read] base_url=${BASE_URL}`);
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
  console.error("[smoke:finance-read] FAILED");
  process.exit(1);
}

console.log("[smoke:finance-read] COMPLETE");
