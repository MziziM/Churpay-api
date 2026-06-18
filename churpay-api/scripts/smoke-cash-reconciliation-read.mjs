#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.CASH_RECONCILIATION_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.CASH_RECONCILIATION_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_ADVANCED = parseBool(process.env.CASH_RECONCILIATION_SMOKE_REQUIRE_ADVANCED, false);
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

let memberFunds = [];
let cashDeposits = [];
let payouts = [];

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
    .slice(0, 360);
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
}

function assertCashGiving(row, label) {
  assertObject(row, `${label} cash giving row was not an object`);
  assertString(row.paymentIntentId, `${label} missing paymentIntentId`);
  assertString(row.status, `${label} missing status`);
  assertString(row.fundId, `${label} missing fundId`);
  assertString(row.fundName, `${label} missing fundName`);
  for (const key of ["amount", "amountGross", "platformFeeAmount", "superadminCutAmount"]) {
    assertNumberLike(row[key], `${label} ${key} was not numeric`);
  }
}

function assertPayout(row, label) {
  assertObject(row, `${label} payout row was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.status, `${label} missing status`);
  assertNumberLike(row.amountZar ?? row.amount, `${label} amount was not numeric`);
  assertNumberLike(row.transactionCount, `${label} transactionCount was not numeric`);
}

function assertCashDeposit(row, label) {
  assertObject(row, `${label} deposit row was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.status, `${label} missing status`);
  assertString(row.depositDate, `${label} missing depositDate`);
  for (const key of ["amount", "matchedCashAmount", "allocationAmount", "allocatedAmount", "differenceAmount"]) {
    assertNumberLike(row[key], `${label} ${key} was not numeric`);
  }
}

async function runJsonCheck({
  name,
  path,
  token,
  method = "GET",
  body,
  expectedStatus = 200,
  optionalAdvanced = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  const featureUnavailable =
    [403, 503].includes(response.status) || (response.status === 404 && expectedStatus !== 404);
  if (optionalAdvanced && !REQUIRE_ADVANCED && featureUnavailable) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "advanced finance unavailable")}`);
    return null;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:cash-reconciliation-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:cash-reconciliation-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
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
      if (!["admin", "super", "accountant", "finance"].includes(role)) {
        throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      }
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "member funds",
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
    name: "admin cash givings list",
    path: "/api/admin/cash-givings?limit=10&includeVerified=1",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.cashGivings, "admin cash givings missing cashGivings array");
      assertMeta(json.meta, "admin cash givings");
      json.cashGivings.slice(0, 3).forEach((row, index) => assertCashGiving(row, `admin cash givings[${index}]`));
    },
  },
  {
    name: "admin pending cash givings list",
    path: "/api/admin/cash-givings?limit=10&status=PREPARED",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.cashGivings, "admin pending cash givings missing cashGivings array");
      assertMeta(json.meta, "admin pending cash givings");
    },
  },
  {
    name: "admin payouts list",
    path: "/api/admin/payouts?limit=5&status=ALL",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.payouts, "admin payouts missing payouts array");
      assertObject(json.summary, "admin payouts missing summary object");
      assertMeta(json.meta, "admin payouts");
      json.payouts.slice(0, 3).forEach((row, index) => assertPayout(row, `admin payouts[${index}]`));
      payouts = json.payouts;
    },
  },
  {
    name: "admin payouts next estimate",
    path: "/api/admin/payouts/next-estimate",
    token: ADMIN_TOKEN,
    assert(json) {
      assertNumberLike(json.estimateZar, "payout next estimate estimateZar was not numeric");
      assertNumberLike(json.transactionCount, "payout next estimate transactionCount was not numeric");
      assertObject(json.pendingSummary, "payout next estimate missing pendingSummary object");
    },
  },
  {
    name: "admin cash deposits list",
    path: "/api/admin/cash-deposits?limit=10",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.deposits, "cash deposits missing deposits array");
      assertMeta(json.meta, "cash deposits");
      json.deposits.slice(0, 3).forEach((row, index) => assertCashDeposit(row, `cash deposits[${index}]`));
      cashDeposits = json.deposits;
    },
  },
];

const guardChecks = [
  {
    name: "member blocked from admin cash givings",
    path: "/api/admin/cash-givings?limit=1",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member cash givings denial missing error");
    },
  },
  {
    name: "member blocked from admin cash deposits",
    path: "/api/admin/cash-deposits?limit=1",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member cash deposits denial missing error");
    },
  },
  {
    name: "cash giving rejects invalid amount",
    path: "/api/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 0 },
    assert(json) {
      assertString(json.error, "invalid cash amount response missing error");
    },
  },
  {
    name: "cash giving rejects missing fund",
    path: "/api/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 10 },
    assert(json) {
      assertString(json.error, "missing fund cash response missing error");
    },
  },
  {
    name: "cash giving handles unknown fund",
    path: "/api/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { amount: 10, fundId: UNKNOWN_UUID },
    assert(json) {
      assertString(json.error, "unknown fund cash response missing error");
    },
  },
  {
    name: "cash giving confirm rejects invalid id",
    path: "/api/admin/cash-givings/not-a-uuid/confirm",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid confirm id response missing error");
    },
  },
  {
    name: "cash giving confirm handles unknown id",
    path: `/api/admin/cash-givings/${UNKNOWN_UUID}/confirm`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown confirm id response missing error");
    },
  },
  {
    name: "cash giving reject requires note",
    path: `/api/admin/cash-givings/${UNKNOWN_UUID}/reject`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "reject missing note response missing error");
    },
  },
  {
    name: "cash giving bulk reject requires note",
    path: "/api/admin/cash-givings/bulk/reject",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "bulk reject missing note response missing error");
    },
  },
  {
    name: "cash deposit create rejects invalid amount",
    path: "/api/admin/cash-deposits",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid deposit amount response missing error");
    },
  },
  {
    name: "cash deposit detail rejects invalid id",
    path: "/api/admin/cash-deposits/not-a-uuid",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid deposit detail response missing error");
    },
  },
  {
    name: "cash deposit detail handles unknown id",
    path: `/api/admin/cash-deposits/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown deposit detail response missing error");
    },
  },
  {
    name: "cash deposit allocation rejects invalid id",
    path: "/api/admin/cash-deposits/not-a-uuid/allocations",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid allocation id response missing error");
    },
  },
  {
    name: "cash deposit allocation handles unknown id",
    path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/allocations`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { allocationType: "ADJUSTMENT", amount: 1 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown allocation response missing error");
    },
  },
  {
    name: "cash deposit reconcile rejects invalid id",
    path: "/api/admin/cash-deposits/not-a-uuid/reconcile",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid reconcile id response missing error");
    },
  },
  {
    name: "cash deposit reconcile handles unknown id",
    path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/reconcile`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown reconcile response missing error");
    },
  },
  {
    name: "statement parse rejects non-pdf",
    path: "/api/admin/statement-imports/parse-file",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fileName: "statement.csv", mimeType: "text/csv", fileBase64: "" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "non-pdf parse response missing error");
    },
  },
  {
    name: "statement parse rejects empty pdf",
    path: "/api/admin/statement-imports/parse-file",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fileName: "statement.pdf", mimeType: "application/pdf", fileBase64: "" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "empty pdf parse response missing error");
    },
  },
  {
    name: "statement import rejects missing fund",
    path: "/api/admin/statement-imports",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { rows: [] },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing fund import response missing error");
    },
  },
  {
    name: "statement import rejects invalid donation mode",
    path: "/api/admin/statement-imports",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: () => ({ fundId: activeFundId(), donationMode: "NAMED", rows: [] }),
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid donation mode import response missing error");
    },
  },
  {
    name: "statement import rejects empty rows",
    path: "/api/admin/statement-imports",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: () => ({ fundId: activeFundId(), donationMode: "UNATTRIBUTED", rows: [] }),
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "empty rows import response missing error");
    },
  },
  {
    name: "payout detail rejects invalid id",
    path: "/api/admin/payouts/not-a-uuid",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "invalid payout detail response missing error");
    },
  },
  {
    name: "payout detail handles unknown id",
    path: `/api/admin/payouts/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "unknown payout detail response missing error");
    },
  },
];

function activeFundId() {
  const fund = memberFunds.find((row) => row?.active !== false && isUuid(row?.id)) || memberFunds.find((row) => isUuid(row?.id));
  return fund?.id || UNKNOWN_UUID;
}

let failed = false;
console.log(`[smoke:cash-reconciliation-read] base_url=${BASE_URL}`);

for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

for (const check of guardChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

const deposit = cashDeposits.find((row) => isUuid(row?.id));
if (deposit) {
  try {
    await runJsonCheck({
      name: "cash deposit detail",
      path: `/api/admin/cash-deposits/${encodeURIComponent(deposit.id)}`,
      token: ADMIN_TOKEN,
      optionalAdvanced: true,
      assert(json) {
        assertObject(json.deposit, "cash deposit detail missing deposit object");
        assertCashDeposit(json.deposit, "cash deposit detail");
        assertArray(json.items, "cash deposit detail missing items array");
        assertArray(json.allocations, "cash deposit detail missing allocations array");
        assertObject(json.summary, "cash deposit detail missing summary object");
        assertNumberLike(json.summary.depositAmount, "cash deposit summary depositAmount was not numeric");
        assertNumberLike(json.summary.differenceAmount, "cash deposit summary differenceAmount was not numeric");
      },
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] cash deposit detail: ${err?.message || err}`);
  }
} else {
  console.log("[skip] cash deposit detail: no matching production data");
}

const payout = payouts.find((row) => isUuid(row?.id));
if (payout) {
  try {
    await runJsonCheck({
      name: "payout detail",
      path: `/api/admin/payouts/${encodeURIComponent(payout.id)}`,
      token: ADMIN_TOKEN,
      assert(json) {
        assertObject(json.payout, "payout detail missing payout object");
        assertPayout(json.payout, "payout detail");
        assertArray(json.transactions, "payout detail missing transactions array");
      },
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] payout detail: ${err?.message || err}`);
  }
} else {
  console.log("[skip] payout detail: no matching production data");
}

if (failed) {
  console.error("[smoke:cash-reconciliation-read] FAILED");
  process.exit(1);
}

console.log(
  `[smoke:cash-reconciliation-read] COMPLETE funds=${memberFunds.length} cashDeposits=${cashDeposits.length} payouts=${payouts.length}`
);
