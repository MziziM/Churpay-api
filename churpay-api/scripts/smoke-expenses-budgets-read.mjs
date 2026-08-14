#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.EXPENSES_BUDGETS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.EXPENSES_BUDGETS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_ADVANCED = parseBool(process.env.EXPENSES_BUDGETS_SMOKE_REQUIRE_ADVANCED, false);
const REQUIRE_CHURCH_PLUS = parseBool(process.env.EXPENSES_BUDGETS_SMOKE_REQUIRE_CHURCH_PLUS, false);
const REPORT_YEAR = parseInteger(process.env.EXPENSES_BUDGETS_SMOKE_YEAR, 2026, { min: 2000, max: 2100 });
const BUDGET_MONTH = normalize(process.env.EXPENSES_BUDGETS_SMOKE_MONTH || "2026-06");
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

let expenses = [];
let budgets = [];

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

function isOptionalAdvancedUnavailable(response) {
  if (REQUIRE_ADVANCED) return false;
  return [402, 403, 503].includes(response.status);
}

function isOptionalChurchPlusUnavailable(response) {
  if (REQUIRE_CHURCH_PLUS) return false;
  return [402, 403, 503].includes(response.status);
}

function assertExpense(row, label) {
  assertObject(row, `${label} expense row was not an object`);
  assertString(row.id, `${label} missing id`);
  assertNumberLike(row.amount, `${label} amount was not numeric`);
  assertNumberLike(row.vatAmount, `${label} vatAmount was not numeric`);
  assertString(row.status, `${label} missing status`);
  assertString(row.expenseDate, `${label} missing expenseDate`);
  assertNumberLike(row.receiptCount, `${label} receiptCount was not numeric`);
}

function assertBudget(row, label) {
  assertObject(row, `${label} budget row was not an object`);
  assertString(row.category, `${label} missing category`);
  assertNumberLike(row.budgetAmount, `${label} budgetAmount was not numeric`);
  assertNumberLike(row.actualAmount, `${label} actualAmount was not numeric`);
  assertNumberLike(row.remaining, `${label} remaining was not numeric`);
  assertNumberLike(row.expenseCount, `${label} expenseCount was not numeric`);
  if (row.id) {
    assertString(row.status, `${label} missing status`);
    assertString(row.source, `${label} missing source`);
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
  optionalChurchPlus = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  if (optionalAdvanced && isOptionalAdvancedUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "advanced finance unavailable")}`);
    return null;
  }
  if (optionalChurchPlus && isOptionalChurchPlusUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "church plus finance unavailable")}`);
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
  console.error("[smoke:expenses-budgets-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:expenses-budgets-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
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
    name: "member blocked from expenses",
    path: "/api/admin/expenses?limit=1",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member expenses denial missing error");
    },
  },
  {
    name: "admin expenses",
    path: "/api/admin/expenses?limit=5",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.expenses, "admin expenses missing expenses array");
      assertObject(json.meta, "admin expenses missing meta object");
      assertNumberLike(json.meta.limit, "admin expenses meta.limit was not numeric");
      assertNumberLike(json.meta.count, "admin expenses meta.count was not numeric");
      assertNumberLike(json.meta.returned, "admin expenses meta.returned was not numeric");
      json.expenses.slice(0, 3).forEach((row, index) => assertExpense(row, `admin expenses[${index}]`));
      expenses = json.expenses;
    },
  },
  {
    name: "admin expenses include voided",
    path: "/api/admin/expenses?limit=3&includeVoided=true",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.expenses, "admin expenses include voided missing expenses array");
      assertObject(json.meta, "admin expenses include voided missing meta object");
      assertNumberLike(json.meta.returned, "admin expenses include voided meta.returned was not numeric");
    },
  },
  {
    name: "admin expenses search",
    path: "/api/admin/expenses?limit=3&search=smoke-search-no-match",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertArray(json.expenses, "admin expenses search missing expenses array");
      assertObject(json.meta, "admin expenses search missing meta object");
      assertNumberLike(json.meta.returned, "admin expenses search meta.returned was not numeric");
    },
  },
  {
    name: "expense create rejects invalid amount",
    path: "/api/admin/expenses",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { category: "Smoke Guard", amount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid expense amount response missing error");
    },
  },
  {
    name: "expense create rejects vat over amount",
    path: "/api/admin/expenses",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { category: "Smoke Guard", amount: 10, vatAmount: 11 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "vat over amount response missing error");
    },
  },
  {
    name: "expense create rejects missing descriptor",
    path: "/api/admin/expenses",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 1, vatAmount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing expense descriptor response missing error");
    },
  },
  {
    name: "expense receipts reject invalid expense id",
    path: "/api/admin/expenses/not-a-uuid/receipts",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid expense receipts id response missing error");
    },
  },
  {
    name: "expense receipts handle unknown expense",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown expense receipts response missing error");
    },
  },
  {
    name: "expense receipt upload rejects invalid expense id",
    path: "/api/admin/expenses/not-a-uuid/receipts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid receipt upload id response missing error");
    },
  },
  {
    name: "expense receipt upload rejects missing file",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { mimeType: "application/pdf", fileBase64: "" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing receipt upload file response missing error");
    },
  },
  {
    name: "expense receipt download rejects invalid ids",
    path: "/api/admin/expenses/not-a-uuid/receipts/not-a-uuid/download",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid receipt download ids response missing error");
    },
  },
  {
    name: "expense receipt download handles unknown ids",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts/${UNKNOWN_UUID}/download`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown receipt download response missing error");
    },
  },
  {
    name: "expense receipt delete rejects invalid ids",
    path: "/api/admin/expenses/not-a-uuid/receipts/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "DELETE",
    expectedStatus: 400,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid receipt delete ids response missing error");
    },
  },
  {
    name: "expense receipt delete handles unknown ids",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "DELETE",
    expectedStatus: 404,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown receipt delete response missing error");
    },
  },
  {
    name: "expense update rejects invalid id",
    path: "/api/admin/expenses/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid expense update id response missing error");
    },
  },
  {
    name: "expense update handles unknown id",
    path: `/api/admin/expenses/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 404,
    body: { amount: 1, category: "Smoke Guard", vatAmount: 0, expenseDate: "2026-06-15" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown expense update response missing error");
    },
  },
  {
    name: "expense approve rejects invalid id",
    path: "/api/admin/expenses/not-a-uuid/approve",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid expense approve id response missing error");
    },
  },
  {
    name: "expense approve handles unknown id",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/approve`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { reason: "Smoke guard only" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown expense approve response missing error");
    },
  },
  {
    name: "expense reject rejects missing reason",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/reject`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing expense reject reason response missing error");
    },
  },
  {
    name: "expense reject handles unknown id",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/reject`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { reason: "Smoke guard only" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown expense reject response missing error");
    },
  },
  {
    name: "expense void rejects invalid id",
    path: "/api/admin/expenses/not-a-uuid/void",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid expense void id response missing error");
    },
  },
  {
    name: "expense void handles unknown id",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/void`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { reason: "Smoke guard only" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "unknown expense void response missing error");
    },
  },
  {
    name: "other income create rejects invalid amount",
    path: "/api/admin/other-income",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { category: "Smoke Guard", amount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid other income amount response missing error");
    },
  },
  {
    name: "other income create rejects missing descriptor",
    path: "/api/admin/other-income",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 1 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing other income descriptor response missing error");
    },
  },
  {
    name: "admin budgets",
    path: `/api/admin/budgets?month=${encodeURIComponent(BUDGET_MONTH)}`,
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertString(json.month, "admin budgets missing month");
      assertArray(json.budgets, "admin budgets missing budgets array");
      assertObject(json.summary, "admin budgets missing summary object");
      for (const key of ["totalBudget", "totalActual", "remaining", "budgetLineCount", "draftCount", "approvedCount", "expectedIncome", "capitalBudget", "reserveContribution", "plannedOutflows", "expectedSurplus", "actualIncome", "actualNet"]) {
        assertNumberLike(json.summary[key], `admin budgets summary.${key} was not numeric`);
      }
      if (typeof json.summary.overBudget !== "boolean") throw new Error("admin budgets summary.overBudget was not boolean");
      assertString(json.summary.approvalStatus, "admin budgets summary.approvalStatus was missing");
      assertObject(json.church, "admin budgets church identity was missing");
      assertString(json.church.name, "admin budgets church name was missing");
      if (json.document) {
        assertObject(json.document, "admin budgets document was not an object");
        assertString(json.document.status, "admin budgets document status was missing");
        for (const key of ["expectedIncome", "capitalBudget", "reserveContribution", "openingBalance", "minimumReserve"]) {
          assertNumberLike(json.document[key], `admin budgets document.${key} was not numeric`);
        }
      }
      json.budgets.slice(0, 3).forEach((row, index) => assertBudget(row, `admin budgets[${index}]`));
      budgets = json.budgets;
    },
  },
  {
    name: "automatic budget prepare rejects invalid month",
    path: "/api/admin/budgets/prepare",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { month: "2026" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid automatic budget month response missing error");
    },
  },
  {
    name: "budget approval rejects invalid month",
    path: "/api/admin/budgets/approve",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { month: "2026" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid budget approval month response missing error");
    },
  },
  {
    name: "budget document save rejects invalid month",
    path: "/api/admin/budgets/document",
    token: ADMIN_TOKEN,
    method: "PUT",
    expectedStatus: 400,
    body: { month: "2026" },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid budget document month response missing error");
    },
  },
  {
    name: "budget save rejects invalid month",
    path: "/api/admin/budgets",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { month: "2026", category: "Smoke Guard", budgetAmount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "invalid budget month response missing error");
    },
  },
  {
    name: "budget save rejects missing category",
    path: "/api/admin/budgets",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { month: BUDGET_MONTH, budgetAmount: 0 },
    optionalAdvanced: true,
    assert(json) {
      assertString(json.error, "missing budget category response missing error");
    },
  },
  {
    name: "annual finance summary",
    path: `/api/admin/reports/annual-summary?year=${REPORT_YEAR}`,
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertNumberLike(json.year, "annual finance summary year was not numeric");
      assertArray(json.months, "annual finance summary missing months array");
      if (json.months.length !== 12) throw new Error(`annual finance summary returned ${json.months.length} months`);
      assertObject(json.summary, "annual finance summary missing summary object");
      for (const key of ["income", "expenses", "net", "incomeCount", "expenseCount"]) {
        assertNumberLike(json.summary[key], `annual finance summary.${key} was not numeric`);
      }
    },
  },
  {
    name: "digital growth report",
    path: "/api/admin/reports/digital-growth?weeks=4",
    token: ADMIN_TOKEN,
    optionalAdvanced: true,
    assert(json) {
      assertObject(json.overview, "digital growth missing overview object");
      assertArray(json.weeklyTrend, "digital growth missing weeklyTrend array");
      assertArray(json.monthlyTrend, "digital growth missing monthlyTrend array");
      assertObject(json.meta, "digital growth missing meta object");
      for (const key of ["thisMonthAmount", "thisMonthExpenses", "thisMonthNet", "configuredRecurringCount", "activeRecurringCount"]) {
        assertNumberLike(json.overview[key], `digital growth overview.${key} was not numeric`);
      }
      if (Number(json.meta.weeks) !== 4) throw new Error(`digital growth meta.weeks was ${json.meta.weeks}`);
    },
  },
  {
    name: "pledges list tier gate/read",
    path: "/api/admin/pledges?limit=5",
    token: ADMIN_TOKEN,
    optionalChurchPlus: true,
    assert(json) {
      assertArray(json.pledges, "pledges missing pledges array");
      assertObject(json.summary, "pledges missing summary object");
      assertObject(json.meta, "pledges missing meta object");
      for (const key of ["active", "pledged", "received", "remaining"]) {
        assertNumberLike(json.summary[key], `pledges summary.${key} was not numeric`);
      }
    },
  },
  {
    name: "pledge create rejects missing fund",
    path: "/api/admin/pledges",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { pledgedAmount: 1, donorName: "Smoke Guard" },
    optionalChurchPlus: true,
    assert(json) {
      assertString(json.error, "missing pledge fund response missing error");
    },
  },
  {
    name: "expense audit logs tier gate/read",
    path: "/api/admin/expense-audit-logs?limit=5",
    token: ADMIN_TOKEN,
    optionalChurchPlus: true,
    assert(json) {
      assertArray(json.logs, "expense audit logs missing logs array");
      assertObject(json.meta, "expense audit logs missing meta object");
      assertNumberLike(json.meta.count, "expense audit logs meta.count was not numeric");
      assertNumberLike(json.meta.returned, "expense audit logs meta.returned was not numeric");
    },
  },
];

let failed = false;
console.log(`[smoke:expenses-budgets-read] base_url=${BASE_URL}`);

for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

console.log(`[summary] expenses=${expenses.length} budgets=${budgets.length} report_year=${REPORT_YEAR} budget_month=${BUDGET_MONTH}`);

if (failed) {
  console.error("[smoke:expenses-budgets-read] FAILED");
  process.exit(1);
}

console.log("[smoke:expenses-budgets-read] COMPLETE");
